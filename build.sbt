name := "CardSignal"
version := "1.0.0"
scalaVersion := "2.13.18"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "4.2.0",
  "org.apache.hadoop" % "hadoop-aws" % "3.5.0",
  "io.github.cdimascio" % "dotenv-java" % "3.2.0",
  "org.apache.kafka" % "kafka-clients" % "4.4.0"
)
libraryDependencies += "org.mongodb.spark" %% "mongo-spark-connector" % "11.1.0"
libraryDependencies += "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0"
Compile / run / fork := true
Compile / run / outputStrategy := Some(StdoutOutput)
Compile / run / javaOptions ++= Seq(
  "-Xmx2g",
  "-Dspark.log.level=WARN",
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
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
  "--add-exports=jdk.naming.dns/com.sun.jndi.dns=java.naming"
)

Compile / unmanagedSourceDirectories ++= {
  val root = baseDirectory.value
  Seq("data", "producer", "spark", "analytics").map(folder => root / folder)
}


addCommandAlias(
  "atlasRead",
  """;set libraryDependencies := libraryDependencies.value.filterNot(_.name == "cardsignal-bloom-filter")""" +
    """;set Compile / sources := (Compile / sources).value.filter(_.getName == "ReadAtlasTransactions.scala")""" +
    ";runMain analytics.ReadAtlasTransactions"
)

libraryDependencies += "cardsignal-bloom-filter" %% "cardsignal-bloom-filter" % "0.1.0-SNAPSHOT"
