plugins {
    id("java-library")
}

group = "bitxon.spring.kafka"
version = "0.0.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    // compile scope is being used to avoid transitive influence on main modules
    compileOnly(platform("org.springframework.boot:spring-boot-dependencies:4.2.1"))
    compileOnly("org.apache.kafka:kafka-clients")
    compileOnly("tools.jackson.core:jackson-databind")

    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}
