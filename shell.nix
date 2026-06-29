{ pkgs ? import <nixpkgs> {} }:

(pkgs.buildFHSEnv {
  name = "cpp-vcpkg-env";
  targetPkgs = pkgs: with pkgs; [
    cmake
    ninja
    clang
    pkg-config
    curl
    zip
    unzip
    git
    llvmPackages.clang-tools
  ];

  profile = ''
    export VCPKG_ROOT="$HOME/vcpkg"

    if [ ! -f "$VCPKG_ROOT/vcpkg" ]; then
      echo "Bootstrap files not found. Starting bootstrap..."
      $VCPKG_ROOT/bootstrap-vcpkg.sh
    fi
  '';

  runScript = "bash";
}).env
