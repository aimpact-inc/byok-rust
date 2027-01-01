[Setup]
AppId=aimpact-inc.byok
AppName=byok
AppVersion={#AppVersion}
AppPublisher=aimpact-inc
DefaultDirName={localappdata}\Programs\byok
PrivilegesRequired=lowest
SetupArchitecture=x64
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
WizardStyle=modern dynamic

[Files]
Source: "payload\*"; DestDir: "{app}"; Flags: recursesubdirs ignoreversion
