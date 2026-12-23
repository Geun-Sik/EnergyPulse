FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package
FROM flink:2.1.3-java17
USER root
COPY --from=build --chown=flink:flink /src/target/energypulse-flink.jar /opt/flink/usrlib/energypulse-flink.jar
USER flink
ENTRYPOINT ["java","-Xms128m","-Xmx448m","-XX:MaxDirectMemorySize=192m","-XX:ActiveProcessorCount=2","-cp","/opt/flink/lib/*:/opt/flink/usrlib/*","dev.energy.EnergyJob"]