Build ECR Image or Lambda Layer for [docs/python-scripts](../python-scripts ) project
```commandline
AWS_REGION=ap-southeast-1
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REPO_NAME=fargate-test-repo
cd docs/python-scripts/aws_batch_job_python_image
docker build -t kafka-producer-python-batch-job .
docker tag kafka-producer-python-batch-job:latest $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:kafka-producer-python-batch-job
docker push $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:kafka-producer-python-batch-job