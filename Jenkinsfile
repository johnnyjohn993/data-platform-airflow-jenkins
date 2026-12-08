pipeline {
    agent any

    environment {
        IMAGE_TAG = "airflow-data-platform:${env.BRANCH_NAME}-${env.BUILD_NUMBER}"
    }

    stages {
        stage('Build Candidate Test Image') {
            steps {
                sh "docker build -t ${IMAGE_TAG} ."
            }
        }

        stage('CI Case 1: Lint & Governance Gates') {
            parallel {
                stage('Ruff Code Linting') {
                    steps {
                        sh "docker run --rm ${IMAGE_TAG} bash -c \"ruff check dags include plugins tests\""
                    }
                }
                stage('DAG Integrity & Policy Rules') {
                    steps {
                        sh "docker run --rm ${IMAGE_TAG} bash -c \"pytest tests/dag_integrity -v\""
                    }
                }
            }
        }

        stage('CI Case 2: Unit & Dry-Run Testing') {
            steps {
                sh "docker run --rm ${IMAGE_TAG} bash -c \"pytest tests/unit -v\""
                sh """
                    docker run --rm ${IMAGE_TAG} bash -c "
                        airflow db migrate &&
                        pytest tests/integration -v
                    "
                """
            }
        }

        stage('Detect Deployment Mode (Two-Speed CD)') {
            when {
                anyOf {
                    branch 'dev'
                    branch 'main'
                }
            }
            steps {
                script {
                    def changedFiles = sh(
                        script: 'git diff --name-only HEAD~1 HEAD 2>/dev/null || echo ""',
                        returnStdout: true
                    ).trim()
                    echo "Changed files:\n${changedFiles}"

                    if (changedFiles =~ /^(?m)(Dockerfile|requirements\.txt|plugins\/)/) {
                        env.DEPLOY_MODE = 'FULL_REBUILD'
                    } else {
                        env.DEPLOY_MODE = 'FAST_SYNC'
                    }
                    echo "Selected deployment path: ${env.DEPLOY_MODE}"
                }
            }
        }

        stage('Deploy to Dev Airflow (:8081)') {
            when {
                branch 'dev'
            }
            steps {
                sh """
                    chmod -R a+rX dags include
                    CONTAINER_RUNNING=\$(docker ps -q -f name=^airflow-dev\$)
                    if [ "\$DEPLOY_MODE" = "FAST_SYNC" ] && [ -n "\$CONTAINER_RUNNING" ]; then
                        echo "Fast-syncing DAGs and SQL/utils to running Dev Airflow..."
                        docker cp ./dags/. airflow-dev:/opt/airflow/dags/
                        docker cp ./include/. airflow-dev:/opt/airflow/include/
                    else
                        echo "Performing full container rollout for Dev Airflow..."
                        docker rm -f airflow-dev || true
                        docker run -d \\
                            --name airflow-dev \\
                            --env-file config/dev.env \\
                            -v airflow-dev-data:/opt/airflow/data \\
                            -p 8081:8080 \\
                            ${IMAGE_TAG} \\
                            bash -c "airflow db migrate && (airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com || true) && airflow standalone"
                    fi
                """
            }
        }

        stage('Deploy to Prod Airflow (:8080)') {
            when {
                branch 'main'
            }
            steps {
                input message: 'Approve release to Production Airflow?'
                sh """
                    chmod -R a+rX dags include
                    CONTAINER_RUNNING=\$(docker ps -q -f name=^airflow-prod\$)
                    if [ "\$DEPLOY_MODE" = "FAST_SYNC" ] && [ -n "\$CONTAINER_RUNNING" ]; then
                        echo "Fast-syncing DAGs and SQL/utils to running Prod Airflow..."
                        docker cp ./dags/. airflow-prod:/opt/airflow/dags/
                        docker cp ./include/. airflow-prod:/opt/airflow/include/
                    else
                        echo "Performing full container rollout for Prod Airflow..."
                        docker rm -f airflow-prod || true
                        docker run -d \\
                            --name airflow-prod \\
                            --env-file config/prod.env \\
                            -v airflow-prod-data:/opt/airflow/data \\
                            -p 8080:8080 \\
                            ${IMAGE_TAG} \\
                            bash -c "airflow db migrate && (airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com || true) && airflow standalone"
                    fi
                """
            }
        }
    }

    post {
        always {
            sh "docker image rm -f ${IMAGE_TAG} || true"
        }
    }
}