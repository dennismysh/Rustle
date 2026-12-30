#!/bin/sh
# Builds the playground into target/playground, a folder of plain files that any web server can hand out.
# Needs: rustup target add wasm32-unknown-unknown; cargo install wasm-bindgen-cli --version 0.2.131
set -e
cd "$(dirname "$0")/.."
out=target/playground
cargo build --profile web --target wasm32-unknown-unknown -p rustle-playground
rm -rf $out
cp -r playground/web $out
wasm-bindgen --target web --no-typescript --remove-name-section --remove-producers-section --out-dir $out --out-name rustle \
  target/wasm32-unknown-unknown/web/rustle_playground.wasm
gzip -9 -n -c $out/rustle_bg.wasm > $out/rustle.wasm.gz
rm $out/rustle_bg.wasm
# The page says how much there is to load.
size=$(wc -c < $out/rustle.wasm.gz | tr -d ' ')
sed "s/ data-engine=/ data-size=\"$size\"&/" playground/web/index.html > $out/index.html
echo "$out is ready: python3 -m http.server -d $out"
