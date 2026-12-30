gpui_platform_windows: Release the platform's COM objects before uninitializing
OLE when it is dropped. A platform that fails to initialize now also
uninitializes OLE and destroys its hidden window.
