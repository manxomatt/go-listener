APP_NAME=go-listener
APP_VERSION?=1.0.0

.PHONY: test build-linux build-linux-arm64 build-windows build-windows-installer build-local clean

test:
	go test -v ./...

# Compile static binary for Ubuntu Linux (amd64)
build-linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o $(APP_NAME)-linux-amd64 .

# Compile static binary for Ubuntu Linux (arm64)
build-linux-arm64:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags="-s -w" -o $(APP_NAME)-linux-arm64 .

# Compile static binary for Windows (amd64)
build-windows:
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -ldflags="-s -w" -o $(APP_NAME)-windows-amd64.exe .

# Build Windows installer (.exe) that installs and registers Windows Service "gsi-listener"
# Requires NSIS (makensis): brew install nsis (macOS) / apt install nsis (Linux)
build-windows-installer: build-windows
	makensis \
		-DAPP_VERSION="$(APP_VERSION)" \
		-DSOURCE_BINARY="$(CURDIR)/$(APP_NAME)-windows-amd64.exe" \
		-DSOURCE_ENV_EXAMPLE="$(CURDIR)/.env.example" \
		-DOUT_FILE="$(CURDIR)/gsi-listener-setup-windows-amd64.exe" \
		installer/windows/gsi-listener.nsi

# Compile for current machine
build-local:
	CGO_ENABLED=0 go build -ldflags="-s -w" -o $(APP_NAME) .

clean:
	rm -f $(APP_NAME) $(APP_NAME)-linux-amd64 $(APP_NAME)-linux-arm64 $(APP_NAME)-windows-amd64.exe gsi-listener-setup-windows-amd64.exe
