"""LSTM autoencoder over short windows of (return_z, volume_z).

The baseline catches single ticks that are far out. This catches windows whose
*shape* is wrong even though no single tick is extreme: volume that stops
clustering the way it normally does, a feed that stutters.

Score = mean squared reconstruction error over the window. The threshold is the
99.9th percentile of errors on held-out normal data plus a 25% margin, saved
with the weights. (p99.5 with no margin gave ~10 false alarms an hour.)

Training uses PyTorch. Scoring is a hand-written NumPy forward pass over the
exported weights, so the running service doesn't need PyTorch at all: the
dashboard went from ~550 MB of RAM to ~60 MB, which is the difference between
fitting on a free 512 MB instance and not.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

FEATURES = ("return", "volume")
CLIP = 8.0     # z-scores beyond this are already caught by the baseline
SCALE = 4.0    # keeps inputs roughly in [-2, 2] for the LSTM


def prepare(window: np.ndarray) -> np.ndarray:
    return np.clip(window, -CLIP, CLIP) / SCALE


# ---------------------------------------------------------------- weights on disk
@dataclass
class Checkpoint:
    window: int
    threshold: float
    weights: dict[str, np.ndarray]   # PyTorch state_dict names, as float32 arrays

    def save(self, path: str) -> None:
        np.savez_compressed(path, __window=self.window, __threshold=self.threshold,
                            **{k.replace(".", "/"): v for k, v in self.weights.items()})

    @classmethod
    def load(cls, path: str) -> Checkpoint:
        with np.load(path) as z:
            w = {k.replace("/", "."): z[k].astype(np.float32) for k in z.files
                 if not k.startswith("__")}
            return cls(int(z["__window"]), float(z["__threshold"]), w)


# ---------------------------------------------------------------- inference (NumPy)
def _sigmoid(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-x))


def _lstm(x: np.ndarray, w: dict, prefix: str) -> tuple[np.ndarray, np.ndarray]:
    """Single-layer LSTM, same maths and gate order (i, f, g, o) as torch.nn.LSTM.

    x: [B, T, in]. Returns (all hidden states [B, T, H], last hidden [B, H]).
    """
    W_ih, W_hh = w[f"{prefix}.weight_ih_l0"], w[f"{prefix}.weight_hh_l0"]
    b = w[f"{prefix}.bias_ih_l0"] + w[f"{prefix}.bias_hh_l0"]
    B, T, _ = x.shape
    H = W_hh.shape[1]
    h = np.zeros((B, H), np.float32)
    c = np.zeros((B, H), np.float32)
    xw = x @ W_ih.T + b                      # input projection for every step at once
    out = np.empty((B, T, H), np.float32)
    for t in range(T):
        gates = xw[:, t] + h @ W_hh.T
        i, f, g, o = np.split(gates, 4, axis=1)
        c = _sigmoid(f) * c + _sigmoid(i) * np.tanh(g)
        h = _sigmoid(o) * np.tanh(c)
        out[:, t] = h
    return out, h


def _linear(x: np.ndarray, w: dict, prefix: str) -> np.ndarray:
    return x @ w[f"{prefix}.weight"].T + w[f"{prefix}.bias"]


def reconstruct(x: np.ndarray, w: dict) -> np.ndarray:
    _, h = _lstm(x, w, "encoder")
    code = np.tanh(_linear(h, w, "to_code"))
    seed = np.repeat(_linear(code, w, "from_code")[:, None, :], x.shape[1], axis=1)
    out, _ = _lstm(seed, w, "decoder")
    return _linear(out, w, "head")


class SequenceScorer:
    def __init__(self, ckpt: Checkpoint):
        self.window = ckpt.window
        self.threshold = ckpt.threshold
        self.w = ckpt.weights

    @classmethod
    def from_path(cls, path: str) -> SequenceScorer:
        return cls(Checkpoint.load(path))

    def score_batch(self, windows: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """windows: [B, T, 2] raw z-scores.

        Returns (total_error [B], per_feature_error [B, 2]).
        """
        x = prepare(windows).astype(np.float32)
        err = ((reconstruct(x, self.w) - x) ** 2).mean(axis=1)   # [B, F]
        return err.mean(axis=1), err


# ---------------------------------------------------------------- training (PyTorch)
def build_model(n_features: int = 2, hidden: int = 32, bottleneck: int = 6):
    import torch
    from torch import nn

    class LSTMAutoencoder(nn.Module):
        def __init__(self):
            super().__init__()
            self.encoder = nn.LSTM(n_features, hidden, batch_first=True)
            self.to_code = nn.Linear(hidden, bottleneck)
            self.from_code = nn.Linear(bottleneck, hidden)
            self.decoder = nn.LSTM(hidden, hidden, batch_first=True)
            self.head = nn.Linear(hidden, n_features)

        def forward(self, x):
            _, (h, _) = self.encoder(x)
            code = torch.tanh(self.to_code(h[-1]))
            seed = self.from_code(code).unsqueeze(1).repeat(1, x.shape[1], 1)
            out, _ = self.decoder(seed)
            return self.head(out)

    return LSTMAutoencoder()


def train(windows: np.ndarray, *, hidden: int = 32, bottleneck: int = 6, epochs: int = 12,
          batch_size: int = 128, lr: float = 2e-3, seed: int = 0, log=print) -> Checkpoint:
    """windows: [N, T, 2] z-scores from normal market data. Needs PyTorch."""
    import torch
    from torch import nn

    torch.manual_seed(seed)
    rng = np.random.default_rng(seed)
    idx = rng.permutation(len(windows))
    split = int(len(idx) * 0.85)
    tr = torch.from_numpy(prepare(windows[idx[:split]]).astype(np.float32))
    va = torch.from_numpy(prepare(windows[idx[split:]]).astype(np.float32))

    model = build_model(windows.shape[2], hidden, bottleneck)
    opt = torch.optim.Adam(model.parameters(), lr=lr)
    for epoch in range(epochs):
        model.train()
        perm = torch.randperm(len(tr))
        total = 0.0
        for i in range(0, len(tr), batch_size):
            batch = tr[perm[i:i + batch_size]]
            loss = (model(batch) - batch).pow(2).mean()
            opt.zero_grad()
            loss.backward()
            nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
            total += loss.item() * len(batch)
        model.eval()
        with torch.no_grad():
            val = (model(va) - va).pow(2).mean().item()
        log(f"epoch {epoch + 1:>2}  train {total / len(tr):.4f}  val {val:.4f}")

    with torch.no_grad():
        errs = (model(va) - va).pow(2).mean(dim=(1, 2)).numpy()
    threshold = float(np.quantile(errs, 0.999)) * 1.25
    log(f"threshold (p99.9 of validation error x1.25): {threshold:.4f}")
    weights = {k: v.detach().cpu().numpy().astype(np.float32)
               for k, v in model.state_dict().items()}
    return Checkpoint(windows.shape[1], threshold, weights)
