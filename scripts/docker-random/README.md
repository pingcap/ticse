# Docker-Random

**Docker-Random** is a tool that allows you to run random tests using **Docker** to create an isolated environment. This collection of scripts facilitates the execution of various random tests, helping us to discover potential issues and vulnerabilities.

## Requirements

To use Docker-Random, ensure that Docker is installed on your system. Docker provides the necessary containerization capabilities to create isolated environments for testing.

## Usage

1. **Get the Code**: Clone the code from the [cloud-storage-engine](https://github.com/tidbcloud/cloud-storage-engine) repository.

2. **Build the Executable**:

    ```shell
    cd scripts/docker-random
    ./make-bin.sh
    ```

    Note that the executable is built as release target by default. If you wish to build it as debug target, execute the following command:

    ```shell
    ./make-bin.sh --debug
    ```

3. **Run the Tests**: After building the executable, execute the random tests by running the main script:

    ```shell
    ./docker-run-random.sh
    ```

    This will initiate the test execution process, creating Docker containers and running the tests.

    You can also specify the *CPU*, *MEMORY*, and *CONCURRENCY* for the tests:

    ```shell
    export CONCURRENCY=12
    export CPU=4
    export MEMORY=5g
    ./docker-run-random.sh
    ```

    It is recommended to set *CPU* to a low value to generate more context switches and expose potential issues caused by incorrect coordination (or execution order) between tasks. For [`random_test_all`](https://github.com/tidbcloud/cloud-storage-engine/blob/cloud-engine/tests/random/test_all.rs), the recommended value is `4`, which is also the default value for *CPU*.

    Set *MEMORY* to an appropriate value as long as no OOM (Out of Memory) issues occur.

    Adjust *CONCURRENCY* based on the *CPU*, *MEMORY*, and available resources of your system.

    Other arguments:

    - `--tmp-path`: This specifies the path to the temporal storage path.

        By default, the data generated during testing is stored in the file system of the Docker runtime, which is typically located at `/var/lib/docker/overlay2`. However, if you prefer to run the tests on a different disk, such as a faster NVMe disk, you can specify the `--tmp-path` argument:

        ```shell
        ./docker-run-random.sh --tmp-path /path/to/tmp
        ```

        Please note that it is recommended to avoid writing data and logs (which are located at `scripts/docker-random/logs`) to the same disk, as this could potentially cause performance issues.

    - `--log-path`: This specifies the path for logs.

    - `--path-with-suffix`: Add git commit and timestamp to the path as suffix. This allows you to invoke another random test without clean up the log & tmp paths.

    - `--test`: This allows you to specify the test case to be run. Currently available test cases are `all`, `with_tidb`, `upgrade`, `replication`, and `cdc`.

        ```shell
        ./docker-run-random.sh --test all
        ```

    - `--tidb-version`: Set the version of TiDB for `with_tidb`, `upgrade`, and `replication` test cases.

        ```shell
        ./docker-run-random.sh --test with_tidb --tidb-version v8.5.3
        ```

        Versions list can be found in [hub.pingcap.net/keyspace/tidb](https://hub.pingcap.net/harbor/projects/116/repositories/tidb).

    - `--pd-version`: Set the version of PD for `with_tidb`, `upgrade`, and `replication` test cases.

        ```shell
        ./docker-run-random.sh --test with_tidb --pd-version v8.5.0
        ```

        Versions list can be found in [hub.pingcap.net/keyspace/pd](https://hub.pingcap.net/harbor/projects/116/repositories/pd).

    - `--tidb-conn-acquire-timeout`: Set the TiDB connection acquire timeout as a human-readable duration. The default is `30s`.

        ```shell
        ./docker-run-random.sh --test with_tidb --tidb-conn-acquire-timeout 45s
        ```

    - `--tpcc-command-timeout`: Set the TPC-C command (prepare/run/check) timeout as a human-readable duration. The default is `30s`.

        ```shell
        ./docker-run-random.sh --test with_tidb --tpcc-command-timeout 600s
        ```

    The build options below apply to `with_tidb`, `replication`, `cdc`, and `upgrade`. The default `all` scenario runs the base image directly and ignores both options.

    For those builds, the default is to check the registry for current component images and reuse available cached layers, including the Rocky Linux package layer.

    - `--no-rebuild-image`: Build the testing image without passing `--pull` to Docker.

    - `--no-build-cache`: Force Docker to rerun all build steps, including the Rocky Linux package update.

    - `--keep-tmp-on-error`: Keep temporary data (e.g. logs of TiDB and PD) on error for debugging.

    - `--memory-profile`: Enable jemalloc heap dumps. Use with `--keep-tmp-on-error` to retain dumps from failed tests. The profile interval is `1GiB` (see `opt.lg_prof_interval` in the [jemalloc manual](https://jemalloc.net/jemalloc.3.html)). Dumps are written under the temporary path specified by `--tmp-path`.

        The test images do not include `jeprof`. To analyze a dump in a running container, install the analysis tools there as root. Install EPEL first so DNF can resolve `jemalloc-devel`:

        ```shell
        docker exec -u 0 random-all-0 dnf install -y epel-release
        docker exec -u 0 random-all-0 dnf install -y jemalloc-devel graphviz ghostscript
        ```

        Replace `random-all-0` with the name of the container running your scenario. For example, to generate a PDF from the first dump of test `000001`:

        ```shell
        docker exec random-all-0 bash -c 'jeprof --pdf /random/random-bin /random-tmp/000001/jeprof.out.10.0.i0.heap > /random-tmp/000001/prof.pdf'
        ```

        With `--tmp-path`, the PDF is also available in the corresponding host-mounted temporary directory. Package installation in a running container is temporary; repeat it in any new container where you need to run `jeprof`.

4. **Analyze the Results**: The logs of failed tests can be found in `scripts/docker-random/error-logs`. You can examine these logs to identify the causes of failure.

5. **Stop the Tests**: The tests will terminate after running for 10000 x *CONCURRENCY* iterations. If you wish to stop the tests before completion, execute the following command:

    ```shell
    ./docker-stop-random.sh
    ```

   Note that the `--test` argument must be the same with the values when running `docker-run-random.sh`.
