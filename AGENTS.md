# Conventions for coding agents

The Kafka transport is built on the libraries of [the backend project](https://github.com/the-backend-project/backend)
and follows its conventions, in its [AGENTS.md](https://github.com/the-backend-project/backend/blob/main/AGENTS.md),
where they apply here. In particular:

- Target Java 25, and don't use language features or APIs newer than Java 25.
- Follow the rules in [Modules](https://the-backend-project.github.io/backend/modules/): each layer speaks its own
  concepts, everything is as private as its users allow, and there are no dependency cycles. The modules use only the
  public API of the backend libraries: `com.github.thxmasj.backend.core.internal` isn't exported to them.
- Run `mvn verify` before opening a pull request. The tests need SQL Server on port 11433 (`bin/start-mssql.sh`) and a
  Kafka broker on port 19092 (`bin/start-kafka.sh`). In a Docker sandbox the database runs on the host: don't start
  one, ask the user to if the tests can't connect.
- After changing what a native image needs, e.g. upgrading `kafka-clients`, check the native image with
  `bin/native-test.sh` after `mvn package -DskipTests`, and update the reachability metadata in
  `inbox/src/main/resources/META-INF/native-image` and `outbox/src/main/resources/META-INF/native-image`.
- After adding or upgrading a dependency or plugin, record the checksums and sort `.mvn/checksums/checksums.sha256`
  with `LC_ALL=C sort`, as the backend project does.
- After changing the inbox or outbox requests, draw the diagrams again with `bin/draw-diagrams.sh`, and look at them,
  in the light and the dark colour scheme, before committing them.
- Keep the README, and the page of the Kafka transport in the backend's docs (`docs/kafka.md`), in line with the change.
- Don't add `Co-Authored-By` trailers for coding agents to commit messages.
- Pass the text of an issue, pull request or comment to `gh` with `--body-file`, never with `--body`.
