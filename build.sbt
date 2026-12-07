// La versión de Scala y de Spark son las de EMR 7 en AWS:
// lo que funciona aquí, funciona allá.
ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version      := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "radar-contratacion",
    libraryDependencies ++= Seq(
      // %% agrega solo la versión de Scala al nombre: spark-sql_2.12
      "org.apache.spark" %% "spark-sql" % "3.5.3",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    // Spark corre en su propia JVM, aparte de la de sbt
    fork := true,
    // lo que imprime el programa sale tal cual, sin [info] ni [error] delante
    outputStrategy := Some(StdoutOutput),
    // Java 17 encierra partes internas que Spark usa; estas opciones se las abren
    javaOptions ++= Seq(
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    )
  )
