import numpy as np
import pytest

from marketpulse.autoencoder import Checkpoint, SequenceScorer, build_model, prepare, train

torch = pytest.importorskip("torch")


def _normal_windows(n, T=16, seed=0):
    """AR(1) volume + white-noise returns, like the synthetic market's z-scores."""
    rng = np.random.default_rng(seed)
    out = np.zeros((n, T, 2), dtype=np.float32)
    for i in range(n):
        v = rng.normal()
        for t in range(T):
            v = 0.85 * v + rng.normal(0, 0.527)
            out[i, t] = (rng.normal(), v / 0.99)
    return out


def test_train_save_load_and_flag_a_broken_window(tmp_path):
    wins = _normal_windows(1500)
    ckpt = train(wins, hidden=16, bottleneck=4, epochs=6, log=lambda *_: None)
    path = tmp_path / "ae.npz"
    ckpt.save(str(path))
    scorer = SequenceScorer(Checkpoint.load(str(path)))
    assert scorer.window == 16

    normal = _normal_windows(200, seed=1)
    broken = normal.copy()
    # volume starts flip-flopping tick to tick: under the 5σ rule each tick is
    # unremarkable, but clustered volume never behaves like this
    broken[:, 4:, 1] = np.where(np.arange(12) % 2 == 0, 4.0, -4.0)
    n_tot, _ = scorer.score_batch(normal)
    b_tot, b_feat = scorer.score_batch(broken)
    assert (n_tot > scorer.threshold).mean() < 0.05
    assert (b_tot > scorer.threshold).mean() > 0.9
    assert (b_feat[:, 1] > b_feat[:, 0]).mean() > 0.9   # it blames volume, correctly


def test_numpy_forward_matches_pytorch():
    torch.manual_seed(3)
    model = build_model(2, 12, 3).eval()
    w = {k: v.detach().numpy().astype(np.float32) for k, v in model.state_dict().items()}
    scorer = SequenceScorer(Checkpoint(20, 1.0, w))
    x = np.random.default_rng(4).normal(size=(9, 20, 2)).astype(np.float32) * 3
    with torch.no_grad():
        xt = torch.from_numpy(prepare(x).astype(np.float32))
        ref = ((model(xt) - xt) ** 2).mean(1).numpy()
    _, per_feat = scorer.score_batch(x)
    assert np.allclose(per_feat, ref, atol=1e-5)
