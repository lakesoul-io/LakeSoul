{
  description = "LakeSoul development environment";

  inputs = {
    nixpkgs.url = "git+https://mirrors.nju.edu.cn/git/nixpkgs.git?ref=nixos-26.05&shallow=1";

    nixpkgs-unstable.url = "github:NixOS/nixpkgs/nixos-unstable";

    # Builds the Rust workspace (dependencies cached as their own derivation)
    # for the container image in `packages.<system>.image`.
    crane.url = "github:ipetkov/crane";

    # The workspace tracks `rust-toolchain.toml` (`channel = "stable"`) and
    # uses APIs newer than nixpkgs' rustc; development shells and image builds
    # take that channel from here.
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = {
    self,
    nixpkgs,
    nixpkgs-unstable,
    crane,
    rust-overlay,
    ...
  }: let
    system = "x86_64-linux";

    pkgs = import nixpkgs {
      inherit system;
    };

    unstable = import nixpkgs-unstable {
      inherit system;
    };

    rustDevToolchain =
      (rust-overlay.lib.mkRustBin {} pkgs).fromRustupToolchainFile ./rust-toolchain.toml;

    hadoopVersion = "3.3.6";
    hadoop = pkgs.stdenvNoCC.mkDerivation {
      pname = "hadoop";
      version = hadoopVersion;

      src = pkgs.fetchurl {
        urls = [
          "https://mirrors.nju.edu.cn/apache/hadoop/common/hadoop-${hadoopVersion}/hadoop-${hadoopVersion}.tar.gz"
          "https://mirrors.huaweicloud.com/apache/hadoop/common/hadoop-${hadoopVersion}/hadoop-${hadoopVersion}.tar.gz"
          "https://archive.apache.org/dist/hadoop/common/hadoop-${hadoopVersion}/hadoop-${hadoopVersion}.tar.gz"
        ];
        hash = "sha512-3j6souBRfktWmoi2PIn64Zy4rGwB/5kPH/jwzA8xKMjooj2wFXfKVioOC7G0o4ifjHQ4TmCc1V5Teq2j3Kqfig==";
      };

      dontStrip = true;

      installPhase = ''
        runHook preInstall
        mkdir -p $out
        cp -R . $out/
        chmod -R u+w $out/bin $out/sbin $out/libexec
        patchShebangs $out/bin $out/sbin $out/libexec
        runHook postInstall
      '';
    };

    formatterPackages = with pkgs; [
      google-java-format
      prettier
      ruff
      scalafmt
      taplo
      treefmt
    ];

    devPackages =
      formatterPackages
      ++ [rustDevToolchain]
      ++ (with pkgs; [
        actionlint
        protobuf_25

        # The `vortex` git dependency's build script runs `flatc` to generate
        # its FlatBuffers bindings (overridable with $FLATC).
        flatbuffers

        clang
        lld
        llvmPackages.libclang

        hadoop

        metals

        postgresql_18

        tzdata

        git
        which
        file
        pkg-config

        unstable.ty

        openssl
      ]);

    envFor = javaPkg: ''
      export CC=${pkgs.clang}/bin/clang
      export CXX=${pkgs.clang}/bin/clang++

      export JAVA_HOME=${javaPkg}
      export HADOOP_HOME=${hadoop}
      export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
      export PATH=$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH
      export CLASSPATH="$HADOOP_CONF_DIR:$HADOOP_HOME/share/hadoop/common/*:$HADOOP_HOME/share/hadoop/common/lib/*:$HADOOP_HOME/share/hadoop/hdfs/*:$HADOOP_HOME/share/hadoop/hdfs/lib/*"

      export TZ=UTC
      export TZDIR=${pkgs.tzdata}/share/zoneinfo

      export LIBCLANG_PATH=${pkgs.llvmPackages.libclang.lib}/lib

      export LD_LIBRARY_PATH=${pkgs.lib.makeLibraryPath [
        pkgs.stdenv.cc.cc.lib
      ]}:$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server

      export MAVEN_OPTS="
        -Xmx4g
        --add-opens=java.base/jdk.internal.misc=ALL-UNNAMED
        --add-opens=java.base/java.nio=ALL-UNNAMED
        --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
        --add-opens=java.base/java.io=ALL-UNNAMED
        -Dio.netty.tryReflectionSetAccessible=true
        -Duser.timezone=UTC
      "

      echo
      echo "LakeSoul Dev Environment"
      echo "Rust : $(rustc --version)"
      echo "Java : $(java -version 2>&1 | head -n1)"
      echo
    '';

    mkDevShell = javaPkg: extraPackages: pkgs.mkShell {
      hardeningDisable = ["fortify" "fortify3"];
      packages = devPackages ++ [javaPkg] ++ extraPackages;
      shellHook = envFor javaPkg;
    };

    #
    # Container image: postgres-lakesoul (coordinator) + lakesoul-worker
    #
    # `/app/<bin>`, TMPDIR=/var/scratch, non-root; the binaries keep their Nix
    # glibc closure, so they run unchanged in the image.

    # Channel from rust-toolchain.toml, minimal profile: the build needs
    # neither rustfmt/clippy nor rust-analyzer.
    rustToolchainFor = p:
      (rust-overlay.lib.mkRustBin {} p).fromRustupToolchain {
        inherit ((fromTOML (builtins.readFile ./rust-toolchain.toml)).toolchain) channel;
        profile = "minimal";
      };
    craneLib = (crane.mkLib pkgs).overrideToolchain rustToolchainFor;

    # Build inputs only: the k8s manifests and the benchmark harness don't
    # invalidate the build. `.cargo` carries the repository rustflags
    # (`+avx2`), so image binaries match local builds.
    rustSrc = pkgs.lib.fileset.toSource {
      root = ./.;
      fileset =
        pkgs.lib.fileset.difference
        (pkgs.lib.fileset.unions [
          ./Cargo.toml
          ./Cargo.lock
          ./.cargo
          ./rust
          ./python
        ])
        (pkgs.lib.fileset.unions [
          ./rust/postgres-lakesoul/k8s
          ./rust/postgres-lakesoul/helm
          ./rust/postgres-lakesoul/benchmark
        ]);
    };

    # 12 characters, like lakesoul-build-info's own `git rev-parse` fallback.
    gitCommit =
      if self ? rev
      then builtins.substring 0 12 self.rev
      else if self ? dirtyRev
      then "${builtins.substring 0 12 self.dirtyRev}-dirty"
      else "unknown";

    # Crane copies the files `cargo package -l` lists from the crate's own
    # directory, so a workspace-inherited README (which `cargo package`
    # places at the crate root) is silently dropped for git dependencies;
    # vortex's `include_str!(.. CARGO_PKG_README ..)` then fails. Put the
    # workspace README where the vendored crate expects it.
    lakesoulVendorDir = craneLib.vendorCargoDeps {
      src = rustSrc;
      overrideVendorGitCheckout = _packages: drv:
        drv.overrideAttrs (old: {
          preInstall =
            (old.preInstall or "")
            + ''
              if [ -f README.md ]; then
                find . -mindepth 2 -name Cargo.toml -print0 | while IFS= read -r -d "" toml; do
                  dir=$(dirname "$toml")
                  if grep -Eq '^readme(\.workspace *= *true| *= *\{ *workspace *= *true *\})' "$toml" \
                    && [ ! -e "$dir/README.md" ]; then
                    cp README.md "$dir/README.md"
                  fi
                done
              fi
            '';
        });
    };

    lakesoulCraneArgs = {
      pname = "lakesoul";
      version = (fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.version;
      src = rustSrc;
      cargoVendorDir = lakesoulVendorDir;
      strictDeps = true;
      doCheck = false;
      # `.cargo/config.toml` points target-dir at rust/target; crane's
      # artifact hooks expect the default.
      CARGO_TARGET_DIR = "target";
      cargoExtraArgs = "--locked -p lakesoul-worker --bin lakesoul-worker -p postgres-lakesoul --bin postgres-lakesoul";
      nativeBuildInputs = with pkgs; [
        protobuf
        # vortex's build script generates FlatBuffers bindings with flatc.
        flatbuffers
        pkg-config
        rustPlatform.bindgenHook
      ];
      FLATC = "${pkgs.flatbuffers}/bin/flatc";
    };

    lakesoulDeps = craneLib.buildDepsOnly (lakesoulCraneArgs
      // {
        # Only `cargo build` artifacts are reused; skip the `cargo check` pass.
        cargoCheckCommand = "true";
        # The dummy source stubs every path crate; the vendored DataFusion
        # crate is a dependency, not workspace code, so keep it real.
        extraDummyScript = ''
          rm -rf $out/rust/third_party
          cp -r ${./rust/third_party} $out/rust/third_party
        '';
      });

    lakesoulBins = craneLib.buildPackage (lakesoulCraneArgs
      // {
        cargoArtifacts = lakesoulDeps;
        # Set here, not in the shared args: a new commit must not invalidate
        # the cached dependency build.
        LAKESOUL_GIT_COMMIT = gitCommit;
      });

    # The PG wire endpoint on its own, for `ghcr.io/<owner>/lakesoul`.
    postgresLakesoul = craneLib.buildPackage (lakesoulCraneArgs
      // {
        pname = "postgres-lakesoul";
        cargoExtraArgs = "--locked -p postgres-lakesoul --bin postgres-lakesoul";
        cargoArtifacts = lakesoulDeps;
        LAKESOUL_GIT_COMMIT = gitCommit;
      });

    lakesoulImage = pkgs.dockerTools.streamLayeredImage {
      name = "lakesoul-k8s";
      # Development stage: one moving tag, pulled with `imagePullPolicy:
      # Always`; the commit stays visible in `--version` and `build_info`.
      tag = "dev";
      contents = [
        lakesoulBins
        pkgs.cacert
        pkgs.dockerTools.fakeNss
      ];
      # The k8s manifests run `/app/postgres-lakesoul` / `/app/lakesoul-worker`.
      extraCommands = ''
        mkdir -p app var/scratch tmp
        chmod 1777 var/scratch tmp
        ln -s ${lakesoulBins}/bin/postgres-lakesoul app/postgres-lakesoul
        ln -s ${lakesoulBins}/bin/lakesoul-worker app/lakesoul-worker
      '';
      config = {
        # `nobody` from fakeNss.
        User = "65534:65534";
        WorkingDir = "/app";
        Env = [
          "TMPDIR=/var/scratch"
          "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
        ];
      };
    };

    # Self-contained evaluation image: PostgreSQL metadata, one worker and the
    # PG wire coordinator in one container. The k8s image above stays the
    # production shape; this one is for `docker compose` / one `docker run`.
    allInOneImage = pkgs.dockerTools.streamLayeredImage {
      name = "lakesoul-all-in-one";
      tag = "dev";
      contents = [
        lakesoulBins
        pkgs.postgresql_18
        pkgs.util-linux
        pkgs.bash
        pkgs.coreutils
        pkgs.gnugrep
        pkgs.cacert
        pkgs.dockerTools.fakeNss
      ];
      extraCommands = ''
        mkdir -p app var/lib/postgresql/data var/scratch var/log/lakesoul \
          warehouse tmp
        chmod 1777 var/scratch tmp
        cp ${./docker/lakesoul-all-in-one/entrypoint.sh} app/entrypoint.sh
        chmod +x app/entrypoint.sh
        cp ${./script/meta_init.sql} app/meta_init.sql
        ln -s ${lakesoulBins}/bin/postgres-lakesoul app/postgres-lakesoul
        ln -s ${lakesoulBins}/bin/lakesoul-worker app/lakesoul-worker
      '';
      config = {
        # The entrypoint starts as root so it can chown bind mounts, then
        # drops every process to nobody (65534) from fakeNss.
        User = "0:0";
        WorkingDir = "/app";
        Entrypoint = ["/app/entrypoint.sh"];
        Env = [
          "PATH=${
            pkgs.lib.makeBinPath [
              pkgs.postgresql_18
              pkgs.util-linux
              pkgs.bash
              pkgs.coreutils
              pkgs.gnugrep
            ]
          }"
          "TMPDIR=/var/scratch"
          "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
          "LANG=C.UTF-8"
        ];
        Labels = {
          "org.opencontainers.image.source" = "https://github.com/lakesoul-io/LakeSoul";
          "org.opencontainers.image.title" = "LakeSoul all-in-one";
          "org.opencontainers.image.description" = "LakeSoul with PostgreSQL metadata, a worker and the PostgreSQL wire endpoint";
          "org.opencontainers.image.licenses" = "Apache-2.0";
        };
        ExposedPorts = {
          "5433/tcp" = {};
          "19090/tcp" = {};
        };
      };
    };

    # PostgreSQL wire endpoint only: connects to an external metadata
    # PostgreSQL and a warehouse prefix supplied at runtime.
    postgresLakesoulImage = pkgs.dockerTools.streamLayeredImage {
      name = "lakesoul";
      tag = "dev";
      contents = [
        postgresLakesoul
        pkgs.bash
        pkgs.coreutils
        pkgs.util-linux
        pkgs.cacert
        pkgs.dockerTools.fakeNss
      ];
      extraCommands = ''
        mkdir -p app var/scratch var/log/lakesoul
        chmod 1777 var/scratch
        cp ${./docker/postgres-lakesoul/entrypoint.sh} app/entrypoint.sh
        chmod +x app/entrypoint.sh
        ln -s ${postgresLakesoul}/bin/postgres-lakesoul app/postgres-lakesoul
      '';
      config = {
        # The entrypoint starts as root so it can chown bind mounts, then
        # drops the endpoint to nobody (65534) from fakeNss.
        User = "0:0";
        WorkingDir = "/app";
        Entrypoint = ["/app/entrypoint.sh"];
        Env = [
          "PATH=${
            pkgs.lib.makeBinPath [
              pkgs.bash
              pkgs.coreutils
              pkgs.util-linux
            ]
          }"
          "TMPDIR=/var/scratch"
          "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
          "LANG=C.UTF-8"
        ];
        Labels = {
          "org.opencontainers.image.source" = "https://github.com/lakesoul-io/LakeSoul";
          "org.opencontainers.image.title" = "LakeSoul PostgreSQL endpoint";
          "org.opencontainers.image.description" = "LakeSoul PostgreSQL wire endpoint";
          "org.opencontainers.image.licenses" = "Apache-2.0";
        };
        ExposedPorts = {
          "5433/tcp" = {};
        };
      };
    };

    # Benchmark runner image (`rust/postgres-lakesoul/benchmark`): the console
    # loads TPC-H data (the PG endpoint is read-only), python3 runs the
    # stdlib-only driver, busybox runs the resource sampler sidecar.
    lakesoulConsole = craneLib.buildPackage (lakesoulCraneArgs
      // {
        pname = "lakesoul-console";
        cargoExtraArgs = "--locked -p lakesoul-console --bin lakesoul-console";
        cargoArtifacts = lakesoulDeps;
        LAKESOUL_GIT_COMMIT = gitCommit;
      });

    benchHarness = pkgs.lib.fileset.toSource {
      root = ./rust/postgres-lakesoul/benchmark;
      fileset = pkgs.lib.fileset.unions [
        ./rust/postgres-lakesoul/benchmark/driver
        ./rust/postgres-lakesoul/benchmark/workloads
        ./rust/postgres-lakesoul/benchmark/datagen
        ./rust/postgres-lakesoul/benchmark/k8s/components/sampler/sampler.sh
      ];
    };

    benchImage = pkgs.dockerTools.streamLayeredImage {
      name = "lakesoul-bench";
      tag = "dev";
      contents = [
        lakesoulConsole
        pkgs.python312
        pkgs.busybox
        # `tc` for the blocked netem fault definitions (k8s/blocked).
        pkgs.iproute2
        pkgs.cacert
        pkgs.dockerTools.fakeNss
      ];
      extraCommands = ''
        mkdir -p bench tmp var/scratch
        chmod 1777 tmp var/scratch
        cp -r ${benchHarness}/. bench/
      '';
      config = {
        User = "65534:65534";
        WorkingDir = "/bench";
        Env = [
          "PYTHONPATH=/bench/driver"
          "PYTHONDONTWRITEBYTECODE=1"
          "TMPDIR=/var/scratch"
          "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
        ];
      };
    };
  in {
    devShells.${system} = {
      formatter = pkgs.mkShell {
        packages = formatterPackages ++ [pkgs.rustfmt];
      };

      default = mkDevShell pkgs.temurin-bin-17 (with pkgs; [
        jdt-language-server
        kubectl
        k9s
      ]);

      jdk11 = mkDevShell pkgs.temurin-bin-11 [];
    };

    packages.${system} = {
      lakesoul = lakesoulBins;
      # `nix build .#image && ./result | docker load`
      image = lakesoulImage;
      # `nix build .#all-in-one-image && ./result | docker load`
      all-in-one-image = allInOneImage;
      # `nix build .#postgres-lakesoul-image && ./result | docker load`
      postgres-lakesoul-image = postgresLakesoulImage;
      # `nix build .#bench-image && ./result | docker load`
      bench-image = benchImage;
    };
  };
}
