pipeline {
  agent any

  environment {
    PYTHONUNBUFFERED = "1"
  }

  stages {
    stage('Checkout') {
      steps {
        checkout scm
      }
    }

    stage('Install') {
      steps {
        sh 'python3 -m venv .venv'
        sh '. .venv/bin/activate && pip install --upgrade pip && pip install -r requirements.txt'
      }
    }

    stage('Test') {
      steps {
        sh '. .venv/bin/activate && pytest -q'
      }
    }

    stage('Package') {
      steps {
        sh 'mkdir -p dist'
        sh 'zip -r dist/banking-realtime-risk-platform.zip src airflow lambda infra conf docs expectations scripts tests README.md requirements.txt pyproject.toml Jenkinsfile Makefile'
      }
    }

    stage('Terraform Validate') {
      steps {
        sh 'terraform -chdir=infra/terraform init -backend=false'
        sh 'terraform -chdir=infra/terraform validate'
      }
    }
  }

  post {
    failure {
      echo 'Pipeline failed. Notify on-call / Slack / PagerDuty integration here.'
    }
  }
}
