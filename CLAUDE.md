# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Talend component tOracleMergeELT: builds and runs an Oracle MERGE statement.
User-facing behaviour and parameters are described in `README.md` and the manuals in `doc/`.

## Build

```bash
mvn clean install                      # test, assemble component(s), copy them to ${custom_component_folder}
mvn test -Dtest=SomeTest#someMethod   # single test class or method
```

Java 17 (`<release>17</release>`); `cimt-talendcomp-maven-plugin` 5.2.1: the components are assembled in the phase `install`, `mvn package` only builds the jar. `custom_component_folder` is defined in `~/.m2/settings.xml`.
`TestOracleMerge` needs an Oracle test database: the connection is read from `/Users/jlolling/development/testdata/oracle_test_db.properties` (`DRIVER_CLASS`, `URL`, `USER`, `PW`), the tables are created with `src/test/resources/oracle_test_tables.sql` (rerunnable; `JOB_INSTANCE_STATUS` is the DDL of talendcomp_tJobInstance, the other tables are derived from the expected MERGE statements). Locally a Docker container `oracle-free` provides it. Use `-DskipTests` when it is unavailable.

## Structure

- `src/main/java` (`de.jlo.datamodel`, `de.jlo.datamodel.ext`, `de.jlo.datamodel.generator`, `de.jlo.talendcomp.oracle`): the runtime library. Generated job code calls these classes by fully qualified name.
- `src/main/components/<Name>/`: `<Name>_java.xml` (descriptor), `*.javajet` (code-generation templates), `<Name>_messages.properties` (labels, `LONG_NAME` required) and the icon. A parameter change usually touches all three plus the library.
- Generated at `install`, do not hand-edit: the `<IMPORTS>` block and HEADER `VERSION`/`RELEASE_DATE` in `_java.xml`, and jars in the component folders. Bump the version in `pom.xml`.
- `de.jlo.datamodel` is a copy, not a shared artifact. Diverged copies exist in talendcomp_tDBMergeELT, talendcomp_tDBTableTransfer and talendcomp_tOracleMergeELT; a fix there may be needed in the siblings too.
