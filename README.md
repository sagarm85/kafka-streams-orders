

## Build ECR Image for the project
```commandline

AWS_REGION=ap-southeast-1
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REPO_NAME=fargate-test-repo

./gradlew clean shadowJar 
aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com
docker build -t order-kafka-aggregator .
docker tag order-kafka-aggregator:latest $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:order-kafka-aggregator

docker push $ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$REPO_NAME:order-kafka-aggregator

```

## Define ECS Task Definition
```json
{
  "family": "kafka-streams-task",
  "containerDefinitions": [
    {
      "name": "kafka-streams-container",
      "image": "105676898724.dkr.ecr.ap-southeast-1.amazonaws.com/fargate-test-repo:order-kafka-aggregator",
      "cpu": 2048,
      "portMappings": [],
      "essential": true,
      "environment": [
        {
          "name": "WINDOW_GRACE_MINUTE",
          "value": "3"
        },
        {
          "name": "KAFKA_BOOTSTRAP_SERVERS",
          "value": "b-3.mskaggregation.43csee.c2.kafka.ap-southeast-1.amazonaws.com:9098,b-1.mskaggregation.43csee.c2.kafka.ap-southeast-1.amazonaws.com:9098,b-2.mskaggregation.43csee.c2.kafka.ap-southeast-1.amazonaws.com:9098"
        },
        {
          "name": "WINDOW_SIZE_MINUTE",
          "value": "5"
        },
        {
          "name": "KAFKA_STREAMS_STATE_DIR",
          "value": "/app/state"
        }
      ],
      "mountPoints": [
        {
          "sourceVolume": "state-store",
          "containerPath": "/app/state"
        }
      ],
      "volumesFrom": [],
      "logConfiguration": {
        "logDriver": "awslogs",
        "options": {
          "awslogs-group": "/ecs/kafka-streams",
          "awslogs-region": "ap-southeast-1",
          "awslogs-stream-prefix": "ecs"
        }
      },
      "systemControls": []
    }
  ],
  "taskRoleArn": "arn:aws:iam::105676898724:role/ecidtpl-poc-kafka-role",
  "executionRoleArn": "arn:aws:iam::105676898724:role/ecsTaskExecutionRole",
  "networkMode": "awsvpc",
  "volumes": [
    {
      "name": "state-store",
      "efsVolumeConfiguration": {
        "fileSystemId": "fs-09751cf76a5f9ea9a",
        "rootDirectory": "/",
        "transitEncryption": "ENABLED"
      }
    }
  ],
  "placementConstraints": [],
  "requiresCompatibilities": [
    "EC2",
    "FARGATE"
  ],
  "cpu": "2048",
  "memory": "4096",
  "runtimePlatform": {
    "cpuArchitecture": "ARM64",
    "operatingSystemFamily": "LINUX"
  }
}
```

Use above json to register the task definition with AWS ECS.
```commandline
aws ecs register-task-definition --cli-input-json file:///Users/<machine-user>/ecs/task_definition.json
```


Run the application using vCPU and Memory defined in the task definition.
```commandline

./gradlew clean shadowJar 

cp build/libs/stream-app.jar ./

docker run --rm \
  --cpus=2 --memory=4g \
  -v "$PWD":/app -w /app \
  openjdk:17 \
  java -Xmx4g -cp stream-app.jar com.service.kakfastreams.orders.PaymentOrderReport