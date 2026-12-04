output "ecr_repository" {
  value = aws_ecr_repository.app.repository_url
}

output "events_bucket" {
  value = aws_s3_bucket.events.bucket
}

output "kafka_bootstrap" {
  value = aws_msk_cluster.this.bootstrap_brokers
}
