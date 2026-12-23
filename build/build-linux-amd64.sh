cd ../cmd/glide-server || exit

export CGO_ENABLED=0
export GOOS=linux
export GOHOSTOS=linux
export GOARCH=amd64

echo 'build...'
go build
echo 'build complete'
cp ../../config/config.toml config.toml
tar -czvf ./glide-server_linux_amd64.tar.gz glide-server config.toml
rm config.toml
rm glide-server
read -p 'complete.'