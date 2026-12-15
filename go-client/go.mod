module github.com/paulrobello/par-rt-db/go-client

go 1.27

// Pin the toolchain past the patched stdlib: GO-2026-7049/7051/7052 fix
// net/http and net/http2 symbols in go1.27.5. Without this line the build
// uses whatever Go the environment provides (CI runners lag on 1.27.4) and
// govulncheck flags reachable http2 symbols in the client.
toolchain go1.27.5

require github.com/coder/websocket v1.8.15
