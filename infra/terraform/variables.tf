variable "region" {
  type    = string
  default = "ap-south-1"
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "At least two, in different AZs, with a NAT route (Yahoo polling + ECR pulls)."
}

variable "image_tag" {
  type    = string
  default = "latest"
}

variable "symbols" {
  type    = string
  default = "AAPL,MSFT,NVDA,TSLA,AMZN,JPM"
}

variable "alert_email" {
  type    = string
  default = ""
}

variable "services" {
  type = map(object({ command = list(string), cpu = number, memory = number, count = number }))
  default = {
    ingest   = { command = ["python", "-m", "services.ingest"], cpu = 256, memory = 512, count = 1 }
    archiver = { command = ["python", "-m", "services.archiver"], cpu = 256, memory = 512, count = 1 }
    detector = { command = ["python", "-m", "services.detect"], cpu = 512, memory = 1024, count = 2 }
  }
}
