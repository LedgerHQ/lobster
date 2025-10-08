@REM lobster launcher script
@REM
@REM Environment:
@REM JAVA_HOME - location of a JDK home dir (optional if java on path)
@REM CFG_OPTS  - JVM options (optional)
@REM Configuration:
@REM LOBSTER_config.txt found in the LOBSTER_HOME.
@setlocal enabledelayedexpansion
@setlocal enableextensions

@echo off


if "%LOBSTER_HOME%"=="" (
  set "APP_HOME=%~dp0\\.."

  rem Also set the old env name for backwards compatibility
  set "LOBSTER_HOME=%~dp0\\.."
) else (
  set "APP_HOME=%LOBSTER_HOME%"
)

set "APP_LIB_DIR=%APP_HOME%\lib\"

rem Detect if we were double clicked, although theoretically A user could
rem manually run cmd /c
for %%x in (!cmdcmdline!) do if %%~x==/c set DOUBLECLICKED=1

rem FIRST we load the config file of extra options.
set "CFG_FILE=%APP_HOME%\LOBSTER_config.txt"
set CFG_OPTS=
call :parse_config "%CFG_FILE%" CFG_OPTS

rem We use the value of the JAVA_OPTS environment variable if defined, rather than the config.
set _JAVA_OPTS=%JAVA_OPTS%
if "!_JAVA_OPTS!"=="" set _JAVA_OPTS=!CFG_OPTS!

rem We keep in _JAVA_PARAMS all -J-prefixed and -D-prefixed arguments
rem "-J" is stripped, "-D" is left as is, and everything is appended to JAVA_OPTS
set _JAVA_PARAMS=
set _APP_ARGS=

set "APP_CLASSPATH=%APP_LIB_DIR%\co.ledger.lobster-3.3.5-rc1+2-4978b931+20251008-1427.jar;%APP_LIB_DIR%\org.scala-lang.scala3-library_3-3.7.3.jar;%APP_LIB_DIR%\org.http4s.http4s-core_3-0.23.32.jar;%APP_LIB_DIR%\org.http4s.http4s-client_3-0.23.32.jar;%APP_LIB_DIR%\org.http4s.http4s-server_3-0.23.32.jar;%APP_LIB_DIR%\org.http4s.http4s-dsl_3-0.23.32.jar;%APP_LIB_DIR%\org.http4s.http4s-ember-client_3-0.23.32.jar;%APP_LIB_DIR%\org.http4s.http4s-ember-server_3-0.23.32.jar;%APP_LIB_DIR%\io.circe.circe-generic_3-0.14.15.jar;%APP_LIB_DIR%\io.circe.circe-literal_3-0.14.15.jar;%APP_LIB_DIR%\org.http4s.http4s-circe_3-0.23.32.jar;%APP_LIB_DIR%\co.fs2.fs2-core_3-3.12.2.jar;%APP_LIB_DIR%\co.fs2.fs2-io_3-3.12.2.jar;%APP_LIB_DIR%\org.gnieh.fs2-data-json-circe_3-1.12.0.jar;%APP_LIB_DIR%\org.gnieh.fs2-data-json-diffson_3-1.12.0.jar;%APP_LIB_DIR%\org.gnieh.diffson-circe_3-4.1.1.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-exporter_3-0.13.2.jar;%APP_LIB_DIR%\com.outr.scribe_3-3.17.0.jar;%APP_LIB_DIR%\com.outr.scribe-slf4j2_3-3.17.0.jar;%APP_LIB_DIR%\com.outr.scribe-cats_3-3.17.0.jar;%APP_LIB_DIR%\com.indoorvivants.toml_3-0.3.0.jar;%APP_LIB_DIR%\org.scala-lang.scala-library-2.13.16.jar;%APP_LIB_DIR%\org.typelevel.case-insensitive_3-1.4.2.jar;%APP_LIB_DIR%\org.typelevel.cats-core_3-2.13.0.jar;%APP_LIB_DIR%\org.typelevel.cats-effect-std_3-3.6.3.jar;%APP_LIB_DIR%\org.typelevel.cats-parse_3-1.0.0.jar;%APP_LIB_DIR%\org.http4s.http4s-crypto_3-0.2.4.jar;%APP_LIB_DIR%\com.comcast.ip4s-core_3-3.7.0.jar;%APP_LIB_DIR%\org.typelevel.literally_3-1.1.0.jar;%APP_LIB_DIR%\org.scodec.scodec-bits_3-1.1.38.jar;%APP_LIB_DIR%\org.typelevel.vault_3-3.6.0.jar;%APP_LIB_DIR%\org.log4s.log4s_3-1.10.0.jar;%APP_LIB_DIR%\org.typelevel.log4cats-slf4j_3-2.7.1.jar;%APP_LIB_DIR%\org.http4s.http4s-ember-core_3-0.23.32.jar;%APP_LIB_DIR%\org.typelevel.keypool_3-0.4.10.jar;%APP_LIB_DIR%\io.circe.circe-core_3-0.14.15.jar;%APP_LIB_DIR%\io.circe.circe-jawn_3-0.14.15.jar;%APP_LIB_DIR%\org.http4s.http4s-jawn_3-0.23.32.jar;%APP_LIB_DIR%\org.typelevel.cats-effect_3-3.6.2.jar;%APP_LIB_DIR%\org.gnieh.fs2-data-json_3-1.12.0.jar;%APP_LIB_DIR%\org.scala-lang.modules.scala-collection-compat_3-2.11.0.jar;%APP_LIB_DIR%\org.portable-scala.portable-scala-reflect_2.13-1.1.3.jar;%APP_LIB_DIR%\org.gnieh.diffson-core_3-4.6.0.jar;%APP_LIB_DIR%\io.circe.circe-parser_3-0.14.6.jar;%APP_LIB_DIR%\org.typelevel.otel4s-core_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-common_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-metrics_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-trace_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-exporter-common_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-exporter-metrics_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-exporter-trace_3-0.13.2.jar;%APP_LIB_DIR%\com.outr.perfolation_3-1.2.12.jar;%APP_LIB_DIR%\com.lihaoyi.sourcecode_3-0.4.2.jar;%APP_LIB_DIR%\com.outr.moduload_3-1.1.7.jar;%APP_LIB_DIR%\org.slf4j.slf4j-api-2.0.17.jar;%APP_LIB_DIR%\com.lihaoyi.fastparse_3-3.1.1.jar;%APP_LIB_DIR%\org.typelevel.shapeless3-deriving_3-3.4.3.jar;%APP_LIB_DIR%\org.typelevel.cats-kernel_3-2.13.0.jar;%APP_LIB_DIR%\org.typelevel.cats-effect-kernel_3-3.6.3.jar;%APP_LIB_DIR%\org.typelevel.log4cats-core_3-2.7.1.jar;%APP_LIB_DIR%\com.twitter.hpack-1.0.2.jar;%APP_LIB_DIR%\io.circe.circe-numbers_3-0.14.15.jar;%APP_LIB_DIR%\org.typelevel.jawn-parser_3-1.6.0.jar;%APP_LIB_DIR%\org.typelevel.jawn-fs2_3-2.4.0.jar;%APP_LIB_DIR%\org.typelevel.cats-mtl_3-1.4.0.jar;%APP_LIB_DIR%\org.gnieh.fs2-data-text_3-1.12.0.jar;%APP_LIB_DIR%\org.gnieh.fs2-data-finite-state_3-1.12.0.jar;%APP_LIB_DIR%\org.typelevel.otel4s-core-common_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-core-metrics_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-core-trace_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-semconv_3-0.13.2.jar;%APP_LIB_DIR%\org.typelevel.otel4s-sdk-exporter-proto_3-0.13.2.jar;%APP_LIB_DIR%\co.fs2.fs2-scodec_3-3.12.0.jar;%APP_LIB_DIR%\io.github.scalapb-json.scalapb-circe_3-0.15.1.jar;%APP_LIB_DIR%\com.lihaoyi.geny_3-1.1.0.jar;%APP_LIB_DIR%\org.typelevel.cats-collections-core_3-0.9.8.jar;%APP_LIB_DIR%\com.thesamet.scalapb.scalapb-runtime_3-0.11.15.jar;%APP_LIB_DIR%\org.scodec.scodec-core_3-2.2.1.jar;%APP_LIB_DIR%\io.github.scalapb-json.scalapb-json-common_3-0.9.0.jar;%APP_LIB_DIR%\org.typelevel.algebra_3-2.10.0.jar;%APP_LIB_DIR%\com.thesamet.scalapb.lenses_3-0.11.15.jar;%APP_LIB_DIR%\com.google.protobuf.protobuf-java-3.19.6.jar"
set "APP_MAIN_CLASS=lobster.Lobster"
set "SCRIPT_CONF_FILE=%APP_HOME%\conf\application.ini"

rem Bundled JRE has priority over standard environment variables
if defined BUNDLED_JVM (
  set "_JAVACMD=%BUNDLED_JVM%\bin\java.exe"
) else (
  if "%JAVACMD%" neq "" (
    set "_JAVACMD=%JAVACMD%"
  ) else (
    if "%JAVA_HOME%" neq "" (
      if exist "%JAVA_HOME%\bin\java.exe" set "_JAVACMD=%JAVA_HOME%\bin\java.exe"
    )
  )
)

if "%_JAVACMD%"=="" set _JAVACMD=java

rem if configuration files exist, prepend their contents to the script arguments so it can be processed by this runner
call :parse_config "%SCRIPT_CONF_FILE%" SCRIPT_CONF_ARGS

call :process_args %SCRIPT_CONF_ARGS% %%*

rem Detect if this java is ok to use.
for /F %%j in ('"%_JAVACMD%" -version  2^>^&1') do (
  if %%~j==java set JAVAINSTALLED=1
  if %%~j==openjdk set JAVAINSTALLED=1
)

rem BAT has no logical or, so we do it OLD SCHOOL! Oppan Redmond Style
set JAVAOK=true
if not defined JAVAINSTALLED set JAVAOK=false

if "%JAVAOK%"=="false" (
  echo.
  echo A Java JDK is not installed or can't be found.
  if not "%JAVA_HOME%"=="" (
    echo JAVA_HOME = "%JAVA_HOME%"
  )
  echo.
  echo Please go to
  echo   http://www.oracle.com/technetwork/java/javase/downloads/index.html
  echo and download a valid Java JDK and install before running lobster.
  echo.
  echo If you think this message is in error, please check
  echo your environment variables to see if "java.exe" and "javac.exe" are
  echo available via JAVA_HOME or PATH.
  echo.
  if defined DOUBLECLICKED pause
  exit /B 1
)

set _JAVA_OPTS=!_JAVA_OPTS! !_JAVA_PARAMS!

if defined CUSTOM_MAIN_CLASS (
    set MAIN_CLASS=!CUSTOM_MAIN_CLASS!
) else (
    set MAIN_CLASS=!APP_MAIN_CLASS!
)

rem Call the application and pass all arguments unchanged.
"%_JAVACMD%" !_JAVA_OPTS! !LOBSTER_OPTS! -cp "%APP_CLASSPATH%" %MAIN_CLASS% !_APP_ARGS!

@endlocal

exit /B %ERRORLEVEL%


rem Loads a configuration file full of default command line options for this script.
rem First argument is the path to the config file.
rem Second argument is the name of the environment variable to write to.
:parse_config
  set _PARSE_FILE=%~1
  set _PARSE_OUT=
  if exist "%_PARSE_FILE%" (
    FOR /F "tokens=* eol=# usebackq delims=" %%i IN ("%_PARSE_FILE%") DO (
      set _PARSE_OUT=!_PARSE_OUT! %%i
    )
  )
  set %2=!_PARSE_OUT!
exit /B 0


:add_java
  set _JAVA_PARAMS=!_JAVA_PARAMS! %*
exit /B 0


:add_app
  set _APP_ARGS=!_APP_ARGS! %*
exit /B 0


rem Processes incoming arguments and places them in appropriate global variables
:process_args
  :param_loop
  shift
  call set _PARAM1=%%0
  set "_TEST_PARAM=%~0"

  if ["!_PARAM1!"]==[""] goto param_afterloop

  if "!_TEST_PARAM!"=="-main" (
    call set CUSTOM_MAIN_CLASS=%%1
    shift
    goto param_loop
  )

  if "!_TEST_PARAM!"=="-java-home" (
    set "JAVA_HOME=%~1"
    set "_JAVACMD=%~1\bin\java.exe"
    shift
    goto param_loop
  )

  if "!_TEST_PARAM!"=="-jvm-debug" (
    set "_JAVA_PARAMS=!_JAVA_PARAMS! -agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=%~1"
    shift
    goto param_loop
  )

  if "!_TEST_PARAM:~0,2!"=="-J" (
    rem strip -J prefix
    call set _TEST_PARAM=!_TEST_PARAM:~2!
    if not "!_TEST_PARAM:~0,5!" == "-XX:+" if not "!_TEST_PARAM:~0,5!" == "-XX:-" if "!_TEST_PARAM:~0,3!" == "-XX" (
      rem special handling for -J-XX since '=' gets parsed away
      for /F "delims== tokens=1,*" %%G in ("!_TEST_PARAM!") DO (
        call set _TEST_PARAM=!_TEST_PARAM!=%%1
        shift
      )
    )
    set _JAVA_PARAMS=!_JAVA_PARAMS! !_TEST_PARAM!
    goto param_loop
  )

  if "!_TEST_PARAM:~0,2!"=="-D" (
    rem test if this was double-quoted property "-Dprop=42"
    for /F "delims== tokens=1,*" %%G in ("!_TEST_PARAM!") DO (
      if not ["%%H"] == [""] (
        set _JAVA_PARAMS=!_JAVA_PARAMS! !_PARAM1!
      ) else if [%1] neq [] (
        rem it was a normal property: -Dprop=42 or -Drop="42"
        call set _PARAM1=%%0=%%1
        set _JAVA_PARAMS=!_JAVA_PARAMS! !_PARAM1!
        shift
      )
    )
    goto param_loop
  )

  set _APP_ARGS=!_APP_ARGS! !_PARAM1!

  goto param_loop
  :param_afterloop

exit /B 0
