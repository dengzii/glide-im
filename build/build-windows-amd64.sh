cd ../cmd/glide-server || exit

export CGO_ENABLED=0
export GOOS=windows
export GOHOSTOS=windows
export GOARCH=amd64

echo 'build...'
go build -o glide-server.exe
echo 'build complete'
cp ../../config/config.toml config.toml
tar -czvf ./glide-server_windows_amd64.tar.gz glide-server.exe config.toml
rm config.toml
rm glide-server.exe
read -p 'complete.'