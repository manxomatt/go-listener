; GSI GPS Listener - Windows Service Installer (NSIS)
; Installs gsi-listener.exe and registers it as a Windows Service named "gsi-listener".

Unicode true
SetCompressor /SOLID lzma

!include "MUI2.nsh"
!include "FileFunc.nsh"
!include "LogicLib.nsh"

!ifndef APP_VERSION
  !define APP_VERSION "1.0.0"
!endif

!ifndef SOURCE_BINARY
  !define SOURCE_BINARY "..\..\go-listener-windows-amd64.exe"
!endif

!ifndef SOURCE_ENV_EXAMPLE
  !define SOURCE_ENV_EXAMPLE "..\..\.env.example"
!endif

!ifndef OUT_FILE
  !define OUT_FILE "..\..\gsi-listener-setup-windows-amd64.exe"
!endif

!define APP_NAME "GSI GPS Listener"
!define SERVICE_NAME "gsi-listener"
!define SERVICE_DISPLAY_NAME "GSI GPS Listener"
!define SERVICE_DESC "GSI Tracking S2 - Go GPS Location Listener Service"
!define EXE_NAME "gsi-listener.exe"
!define PUBLISHER "GSI Tracking"
!define REG_APP_KEY "Software\GSI Tracking\gsi-listener"
!define REG_UNINSTALL_KEY "Software\Microsoft\Windows\CurrentVersion\Uninstall\gsi-listener"

Name "${APP_NAME} ${APP_VERSION}"
OutFile "${OUT_FILE}"
InstallDir "$PROGRAMFILES64\GSI Listener"
InstallDirRegKey HKLM "${REG_APP_KEY}" "InstallDir"
RequestExecutionLevel admin
BrandingText "${PUBLISHER} - ${APP_NAME}"

; Modern UI configuration
!define MUI_ABORTWARNING
!define MUI_WELCOMEPAGE_TITLE "Welcome to ${APP_NAME} Setup"
!define MUI_WELCOMEPAGE_TEXT "Setup will install ${APP_NAME} on your computer and register it as a Windows Service named '${SERVICE_NAME}'.$\r$\n$\r$\nClick Next to continue."
!define MUI_FINISHPAGE_TITLE "${APP_NAME} Installed"
!define MUI_FINISHPAGE_TEXT "${APP_NAME} has been installed and registered as Windows Service '${SERVICE_NAME}'.$\r$\n$\r$\nEdit '$INSTDIR\.env' to configure your database and listener settings, then restart the '${SERVICE_NAME}' service."

; Installer pages
!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

; Uninstaller pages
!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

; Language
!insertmacro MUI_LANGUAGE "English"

Function .onInit
  SetRegView 64
  SetShellVarContext all
FunctionEnd

Function un.onInit
  SetRegView 64
  SetShellVarContext all
FunctionEnd

Section "Install" SecInstall
  SectionIn RO

  ; Stop and remove any existing service before overwriting binary (upgrade support)
  DetailPrint "Checking existing ${SERVICE_NAME} service..."
  nsExec::ExecToLog '"$SYSDIR\sc.exe" stop "${SERVICE_NAME}"'
  Pop $0
  ${If} $0 == 0
    DetailPrint "Waiting for ${SERVICE_NAME} service to stop..."
    Sleep 2500
  ${EndIf}

  nsExec::ExecToLog '"$SYSDIR\sc.exe" delete "${SERVICE_NAME}"'
  Pop $0
  ${If} $0 == 0
    Sleep 1500
  ${EndIf}

  ; Copy application files
  SetOutPath "$INSTDIR"
  File "/oname=${EXE_NAME}" "${SOURCE_BINARY}"
  File "/oname=.env.example" "${SOURCE_ENV_EXAMPLE}"

  ; Preserve existing .env on upgrade; create from .env.example on fresh install
  ${IfNot} ${FileExists} "$INSTDIR\.env"
    CopyFiles /SILENT "$INSTDIR\.env.example" "$INSTDIR\.env"
  ${EndIf}

  CreateDirectory "$INSTDIR\logs"

  ; Register Windows Service
  DetailPrint "Registering Windows Service '${SERVICE_NAME}'..."
  nsExec::ExecToLog '"$SYSDIR\sc.exe" create "${SERVICE_NAME}" binPath= "\"$INSTDIR\${EXE_NAME}\"" start= auto DisplayName= "${SERVICE_DISPLAY_NAME}"'
  Pop $0
  ${If} $0 != 0
    ; Fallback: if service was marked for deletion/already exists, update its config
    nsExec::ExecToLog '"$SYSDIR\sc.exe" config "${SERVICE_NAME}" binPath= "\"$INSTDIR\${EXE_NAME}\"" start= auto DisplayName= "${SERVICE_DISPLAY_NAME}"'
    Pop $0
  ${EndIf}

  ${If} $0 != 0
    MessageBox MB_OK|MB_ICONEXCLAMATION "Failed to register Windows Service '${SERVICE_NAME}' (exit code $0). Please check Administrator permissions."
    Abort
  ${EndIf}

  ; Set service description and automatic recovery on failure
  nsExec::ExecToLog '"$SYSDIR\sc.exe" description "${SERVICE_NAME}" "${SERVICE_DESC}"'
  Pop $0
  nsExec::ExecToLog '"$SYSDIR\sc.exe" failure "${SERVICE_NAME}" reset= 86400 actions= restart/5000/restart/10000/restart/30000'
  Pop $0

  ; Start service
  DetailPrint "Starting Windows Service '${SERVICE_NAME}'..."
  nsExec::ExecToLog '"$SYSDIR\sc.exe" start "${SERVICE_NAME}"'
  Pop $0
  ${If} $0 != 0
    DetailPrint "Warning: Service '${SERVICE_NAME}' returned exit code $0 on start. Check $INSTDIR\logs\${SERVICE_NAME}.log."
  ${EndIf}

  ; Write uninstaller
  WriteUninstaller "$INSTDIR\uninstall.exe"

  ; Start Menu shortcuts
  CreateDirectory "$SMPROGRAMS\GSI Listener"
  CreateShortcut "$SMPROGRAMS\GSI Listener\Edit Configuration (.env).lnk" "$WINDIR\notepad.exe" '"$INSTDIR\.env"'
  CreateShortcut "$SMPROGRAMS\GSI Listener\Open Logs Folder.lnk" "$INSTDIR\logs"
  CreateShortcut "$SMPROGRAMS\GSI Listener\Uninstall ${APP_NAME}.lnk" "$INSTDIR\uninstall.exe"

  ; Registry keys for InstallDir and Add/Remove Programs
  WriteRegStr HKLM "${REG_APP_KEY}" "InstallDir" "$INSTDIR"
  WriteRegStr HKLM "${REG_APP_KEY}" "Version" "${APP_VERSION}"

  WriteRegStr HKLM "${REG_UNINSTALL_KEY}" "DisplayName" "${APP_NAME}"
  WriteRegStr HKLM "${REG_UNINSTALL_KEY}" "DisplayVersion" "${APP_VERSION}"
  WriteRegStr HKLM "${REG_UNINSTALL_KEY}" "Publisher" "${PUBLISHER}"
  WriteRegStr HKLM "${REG_UNINSTALL_KEY}" "InstallLocation" "$INSTDIR"
  WriteRegStr HKLM "${REG_UNINSTALL_KEY}" "UninstallString" '"$INSTDIR\uninstall.exe"'
  WriteRegStr HKLM "${REG_UNINSTALL_KEY}" "QuietUninstallString" '"$INSTDIR\uninstall.exe" /S'
  WriteRegDWORD HKLM "${REG_UNINSTALL_KEY}" "NoModify" 1
  WriteRegDWORD HKLM "${REG_UNINSTALL_KEY}" "NoRepair" 1

  ${GetSize} "$INSTDIR" "/S=0K" $0 $1 $2
  IntFmt $0 "0x%08X" $0
  WriteRegDWORD HKLM "${REG_UNINSTALL_KEY}" "EstimatedSize" "$0"
SectionEnd

Section "Uninstall"
  ; Stop and delete Windows Service
  DetailPrint "Stopping Windows Service '${SERVICE_NAME}'..."
  nsExec::ExecToLog '"$SYSDIR\sc.exe" stop "${SERVICE_NAME}"'
  Pop $0
  Sleep 2000

  DetailPrint "Removing Windows Service '${SERVICE_NAME}'..."
  nsExec::ExecToLog '"$SYSDIR\sc.exe" delete "${SERVICE_NAME}"'
  Pop $0
  Sleep 1000

  ; Remove installed binaries & uninstaller
  Delete "$INSTDIR\${EXE_NAME}"
  Delete "$INSTDIR\.env.example"
  Delete "$INSTDIR\uninstall.exe"

  ; Optionally remove user config & logs (preserved in silent mode)
  ${IfNot} ${Silent}
    MessageBox MB_YESNO|MB_ICONQUESTION "Remove configuration file (.env) and logs folder as well?" IDNO skip_user_data
      Delete "$INSTDIR\.env"
      RMDir /r "$INSTDIR\logs"
    skip_user_data:
  ${EndIf}

  RMDir "$INSTDIR"

  ; Remove Start Menu shortcuts
  Delete "$SMPROGRAMS\GSI Listener\Edit Configuration (.env).lnk"
  Delete "$SMPROGRAMS\GSI Listener\Open Logs Folder.lnk"
  Delete "$SMPROGRAMS\GSI Listener\Uninstall ${APP_NAME}.lnk"
  RMDir "$SMPROGRAMS\GSI Listener"

  ; Remove registry keys
  DeleteRegKey HKLM "${REG_UNINSTALL_KEY}"
  DeleteRegKey HKLM "${REG_APP_KEY}"
SectionEnd
