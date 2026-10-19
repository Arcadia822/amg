#ifndef MAC_HOST_H
#define MAC_HOST_H

#ifdef __cplusplus
extern "C" {
#endif

void InitMacApp(void);
void RunMacApp(void);
void LoadTargetURL(const char *urlString);
void LoadHTMLContent(const char *htmlString);
void ShowMainWindow(void);
void TerminateMacApp(void);

// Hands one base64-encoded management envelope {"id","status","body"} back to the
// injected page bridge.
void AMGResolveNativeRequest(const char *base64Envelope);

#ifdef __cplusplus
}
#endif

#endif
