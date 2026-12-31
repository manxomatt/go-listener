//go:build windows

package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"unsafe"
)

const (
	windowsServiceName = "gsi-listener"

	serviceWin32OwnProcess = 0x00000010

	serviceStopped      = 0x00000001
	serviceStartPending = 0x00000002
	serviceStopPending  = 0x00000003
	serviceRunning      = 0x00000004

	serviceAcceptStop     = 0x00000001
	serviceAcceptShutdown = 0x00000004

	serviceControlStop        = 0x00000001
	serviceControlInterrogate = 0x00000004
	serviceControlShutdown    = 0x00000005

	errFailedServiceControllerConnect = syscall.Errno(1063)
	errServiceSpecificError           = 1066
	noError                           = 0

	maxServiceLogSizeBytes = 20 * 1024 * 1024 // 20 MB
)

type serviceTableEntry struct {
	ServiceName *uint16
	ServiceProc uintptr
}

type serviceStatus struct {
	ServiceType             uint32
	CurrentState            uint32
	ControlsAccepted        uint32
	Win32ExitCode           uint32
	ServiceSpecificExitCode uint32
	CheckPoint              uint32
	WaitHint                uint32
}

var (
	advapi32                        = syscall.NewLazyDLL("advapi32.dll")
	procStartServiceCtrlDispatcherW = advapi32.NewProc("StartServiceCtrlDispatcherW")
	procRegisterServiceCtrlHandlerW = advapi32.NewProc("RegisterServiceCtrlHandlerExW")
	procSetServiceStatus            = advapi32.NewProc("SetServiceStatus")

	svcCallbacksOnce    sync.Once
	svcMainCallback     uintptr
	svcCtlCallback      uintptr
	svcNamePtr          *uint16
	svcStatusHandle     uintptr
	svcStatusMu         sync.Mutex
	svcCurrentStatus    serviceStatus
	svcControlCh        chan uint32
	svcRunErr           error
)

func runEntrypoint() error {
	namePtr, err := syscall.UTF16PtrFromString(windowsServiceName)
	if err != nil {
		return err
	}

	svcCallbacksOnce.Do(func() {
		svcMainCallback = syscall.NewCallback(winServiceMain)
		svcCtlCallback = syscall.NewCallback(winServiceCtlHandler)
	})

	svcNamePtr = namePtr
	svcControlCh = make(chan uint32, 4)
	svcRunErr = nil

	table := []serviceTableEntry{
		{ServiceName: namePtr, ServiceProc: svcMainCallback},
		{ServiceName: nil, ServiceProc: 0},
	}

	r1, _, callErr := procStartServiceCtrlDispatcherW.Call(uintptr(unsafe.Pointer(&table[0])))
	if r1 == 0 {
		if callErr == errFailedServiceControllerConnect {
			// Started interactively from terminal/Explorer, not by Windows SCM.
			return runConsole()
		}
		return fmt.Errorf("StartServiceCtrlDispatcherW failed: %w", callErr)
	}
	return svcRunErr
}

func setWinServiceStatus(state, accepts, win32Exit, svcExit, checkPoint, waitHint uint32) {
	svcStatusMu.Lock()
	defer svcStatusMu.Unlock()

	if svcStatusHandle == 0 {
		return
	}
	svcCurrentStatus = serviceStatus{
		ServiceType:             serviceWin32OwnProcess,
		CurrentState:            state,
		ControlsAccepted:        accepts,
		Win32ExitCode:           win32Exit,
		ServiceSpecificExitCode: svcExit,
		CheckPoint:              checkPoint,
		WaitHint:                waitHint,
	}
	_, _, _ = procSetServiceStatus.Call(svcStatusHandle, uintptr(unsafe.Pointer(&svcCurrentStatus)))
}

func winServiceCtlHandler(ctl, evtype, evdata, context uintptr) uintptr {
	cmd := uint32(ctl)
	switch cmd {
	case serviceControlStop, serviceControlShutdown:
		setWinServiceStatus(serviceStopPending, 0, noError, 0, 1, 15000)
		select {
		case svcControlCh <- cmd:
		default:
		}
	case serviceControlInterrogate:
		svcStatusMu.Lock()
		st := svcCurrentStatus
		handle := svcStatusHandle
		svcStatusMu.Unlock()
		if handle != 0 {
			_, _, _ = procSetServiceStatus.Call(handle, uintptr(unsafe.Pointer(&st)))
		}
	}
	return noError
}

func winServiceMain(argc, argv uintptr) uintptr {
	h, _, _ := procRegisterServiceCtrlHandlerW.Call(
		uintptr(unsafe.Pointer(svcNamePtr)),
		svcCtlCallback,
		0,
	)
	if h == 0 {
		return 1
	}

	svcStatusMu.Lock()
	svcStatusHandle = h
	svcStatusMu.Unlock()
	defer func() {
		svcStatusMu.Lock()
		svcStatusHandle = 0
		svcStatusMu.Unlock()
	}()

	setWinServiceStatus(serviceStartPending, 0, noError, 0, 1, 10000)

	// Windows services start in C:\Windows\System32 by default.
	// Switch to the executable directory so .env and relative paths work cleanly.
	exeDir := "."
	if exePath, err := os.Executable(); err == nil {
		exeDir = filepath.Dir(exePath)
		_ = os.Chdir(exeDir)
	}

	// Pre-load .env to check optional LOG_FILE before redirecting logs.
	LoadEnvFile(filepath.Join(exeDir, ".env"))
	logFile, err := setupWindowsServiceLog(exeDir)
	if err == nil && logFile != nil {
		defer logFile.Close()
	}

	log.Printf("[INFO] Starting Windows service %q in %s", windowsServiceName, exeDir)

	stopCh := make(chan struct{})
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runServer(stopCh)
	}()

	setWinServiceStatus(serviceRunning, serviceAcceptStop|serviceAcceptShutdown, noError, 0, 0, 0)

	var exitErr error
	select {
	case cmd := <-svcControlCh:
		log.Printf("[INFO] Received Windows service control command (%d), stopping...", cmd)
		close(stopCh)
		exitErr = <-doneCh
	case exitErr = <-doneCh:
		if exitErr != nil {
			log.Printf("[ERROR] Service exited unexpectedly: %v", exitErr)
		}
	}

	svcRunErr = exitErr
	if exitErr != nil {
		setWinServiceStatus(serviceStopped, 0, errServiceSpecificError, 1, 0, 0)
	} else {
		setWinServiceStatus(serviceStopped, 0, noError, 0, 0, 0)
	}
	return noError
}

func setupWindowsServiceLog(exeDir string) (*os.File, error) {
	logPath := os.Getenv("LOG_FILE")
	if logPath == "" {
		logPath = filepath.Join(exeDir, "logs", windowsServiceName+".log")
	} else if !filepath.IsAbs(logPath) {
		logPath = filepath.Join(exeDir, logPath)
	}

	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		return nil, err
	}

	// Rotate log file if it exceeds maxServiceLogSizeBytes.
	if info, err := os.Stat(logPath); err == nil && info.Size() >= maxServiceLogSizeBytes {
		oldPath := logPath + ".old"
		_ = os.Remove(oldPath)
		_ = os.Rename(logPath, oldPath)
	}

	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	log.SetOutput(f)
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	return f, nil
}
