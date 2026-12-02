ThisBuild / scalaVersion := "2.13.15"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / organization := "com.smartcart"

val PekkoVersion         = "1.0.2"
val PekkoKafkaVersion    = "1.0.0"
val SparkVersion         = "3.5.2"
val PlaySlickVersion     = "5.1.0"
val PostgresVersion      = "42.7.4"
val PlayJsonVersion      = "2.10.5"

lazy val common = (project in file("smartcart-common"))
  .settings(
    name := "smartcart-common",
    libraryDependencies ++= Seq(
      "com.typesafe.play" %% "play-json" % PlayJsonVersion
    )
  )

lazy val api = (project in file("smartcart-api"))
  .enablePlugins(PlayScala)
  .dependsOn(common)
  .settings(
    name := "smartcart-api",
    libraryDependencies ++= Seq(
      "com.typesafe.play" %% "play-slick"            % PlaySlickVersion,
      "com.typesafe.play" %% "play-slick-evolutions" % PlaySlickVersion,
      "org.postgresql"    %  "postgresql"            % PostgresVersion,
      "org.apache.pekko"  %% "pekko-actor-typed"     % PekkoVersion,
      "org.apache.pekko"  %% "pekko-stream"          % PekkoVersion,
      "org.apache.pekko"  %% "pekko-connectors-kafka" % PekkoKafkaVersion
    ),
    scalacOptions ++= Seq("-deprecation", "-feature")
  )

lazy val engine = (project in file("smartcart-engine"))
  .dependsOn(common)
  .settings(
    name := "smartcart-engine",
    libraryDependencies ++= Seq(
      "org.apache.pekko"  %% "pekko-actor-typed"      % PekkoVersion,
      "org.apache.pekko"  %% "pekko-stream"           % PekkoVersion,
      "org.apache.pekko"  %% "pekko-connectors-kafka" % PekkoKafkaVersion,
      "com.typesafe"      %  "config"                 % "1.4.3",
      "ch.qos.logback"    %  "logback-classic"        % "1.5.12"
    )
  )

// Analytics não depende de common para evitar conflito de Jackson com Spark
lazy val analytics = (project in file("smartcart-analytics"))
  .settings(
    name := "smartcart-analytics",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql"             % SparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10"  % SparkVersion
    )
  )

lazy val root = (project in file("."))
  .aggregate(common, api, engine, analytics)
  .settings(name := "smartcart-live")