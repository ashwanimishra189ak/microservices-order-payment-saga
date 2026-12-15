def runMvn(String goals) {
    if (isUnix()) {
        sh "mvn -B ${goals}"
    } else {
        bat "mvn -B ${goals}"
    }
}

@NonCPS
Map<String, String> extractJacocoMetrics(String xmlText) {
    def lineMatcher = (xmlText =~ /<counter type="LINE" missed="(\d+)" covered="(\d+)"\/>/)
    def instrMatcher = (xmlText =~ /<counter type="INSTRUCTION" missed="(\d+)" covered="(\d+)"\/>/)
    def lastLine = null
    while (lineMatcher.find()) {
        lastLine = [lineMatcher.group(1) as int, lineMatcher.group(2) as int]
    }
    def lastInstr = null
    while (instrMatcher.find()) {
        lastInstr = [instrMatcher.group(1) as int, instrMatcher.group(2) as int]
    }
    def formatPct = { pair ->
        if (pair == null) return 'N/A'
        int total = pair[0] + pair[1]
        return total > 0 ? String.format('%.2f%%', (pair[1] * 100.0) / total) : 'N/A'
    }
    return [line: formatPct(lastLine), instruction: formatPct(lastInstr)]
}

def summarizeBuildMetrics() {
    def modules = ['common-events', 'order-service', 'inventory-service', 'payment-service']
    def summaryLines = ["=== Microservices CI Build & Coverage Summary ===",
                        "Build Duration: ${currentBuild.durationString}"]

    modules.each { mod ->
        def jacocoXml = "${mod}/target/site/jacoco/jacoco.xml"
        if (fileExists(jacocoXml)) {
            def metrics = extractJacocoMetrics(readFile(jacocoXml))
            summaryLines << "Module ${mod}: Line Coverage = ${metrics.line}, Instruction Coverage = ${metrics.instruction}"
        }
    }
    echo summaryLines.join('\n')
}

pipeline {
    agent any

    options {
        timestamps()
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '20'))
    }

    environment {
        MAVEN_OPTS = '-Xmx1024m'
        PIPELINE_START_EPOCH = "${System.currentTimeMillis()}"
    }

    stages {
        stage('Checkout & Environment') {
            steps {
                checkout scm
                script {
                    if (isUnix()) {
                        sh 'java -version && mvn -version'
                    } else {
                        bat 'java -version && mvn -version'
                    }
                }
            }
        }

        stage('Build & Compile') {
            steps {
                runMvn('-T 1C clean test-compile')
            }
        }

        stage('JUnit Tests & JaCoCo Coverage') {
            steps {
                runMvn('test')
            }
        }

        stage('Package Microservice JARs') {
            steps {
                runMvn('package -DskipTests')
            }
        }

        stage('Report Coverage & Build Time') {
            steps {
                script {
                    long elapsedMs = System.currentTimeMillis() - (env.PIPELINE_START_EPOCH as long)
                    echo "Total Pipeline Execution Time: ${elapsedMs / 1000.0} s"
                    summarizeBuildMetrics()
                }
            }
        }
    }

    post {
        always {
            junit allowEmptyResults: false, testResults: '**/target/surefire-reports/*.xml'
            recordCoverage(
                tools: [[parser: 'JACOCO', pattern: '**/target/site/jacoco/jacoco.xml']],
                qualityGates: [
                    [threshold: 80.0, metric: 'LINE', baseline: 'PROJECT', unstable: true]
                ]
            )
            archiveArtifacts(
                artifacts: 'order-service/target/order-service-*.jar,inventory-service/target/inventory-service-*.jar,payment-service/target/payment-service-*.jar,**/target/site/jacoco/jacoco.xml',
                fingerprint: true
            )
        }
        success {
            echo "CI Pipeline succeeded in ${currentBuild.durationString}"
        }
        failure {
            echo "CI Pipeline failed after ${currentBuild.durationString}"
        }
    }
}
