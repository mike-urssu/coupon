# coupon-api, coupon-consumer 공용 이미지. 빌드는 scripts/build-push.sh가 한다 (bootJar를 먼저 만든다).
#   docker build --build-arg MODULE=coupon-api -t <이미지> .
FROM eclipse-temurin:21-jre

ARG MODULE

# root가 아닌 고정 uid로 실행한다. k8s의 runAsNonRoot는 숫자 uid여야 확인할 수 있다.
RUN groupadd --system --gid 10001 app && useradd --system --uid 10001 --gid app --no-create-home app

WORKDIR /app
# -plain.jar(라이브러리 미포함)는 제외하고 실행 가능한 bootJar만 복사한다
COPY ${MODULE}/build/libs/${MODULE}-*-SNAPSHOT.jar app.jar

USER 10001
# 컨테이너 메모리 제한(limits)의 75%를 힙으로 쓴다. 나머지는 메타스페이스, 스레드 스택, 네이티브 메모리용
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
