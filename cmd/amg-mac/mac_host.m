#import <Cocoa/Cocoa.h>
#import <WebKit/WebKit.h>
#import "mac_host.h"
#include <string.h>

extern void goOnUIReady(void);
extern void goOnMenuOpen(void);
extern void goOnMenuQuit(void);
extern void goOnWindowClose(void);
extern void goOnNavigationFinished(const char *url);
extern void goOnNavigationFailed(const char *url, const char *error);
// The page bridge hands one request over as a strdup'ed JSON copy that Go owns and
// frees, together with a strdup'ed copy of the origin the native frame actually
// reports. The payload carries method, path and body only: the management key never
// travels through the page, and the origin is stated by WebKit rather than by the
// document, so a page cannot claim an origin it does not have.
extern void goOnNativeRequest(char *payloadJson, char *frameOrigin);
// goTrustedOrigin returns the one document origin the bridge serves. It is a
// malloc'ed string the caller frees, and empty until the gateway reports its
// listen address.
extern char *goTrustedOrigin(void);

@interface AMGAppDelegate : NSObject <NSApplicationDelegate, NSWindowDelegate, WKNavigationDelegate, WKScriptMessageHandler>
@property (nonatomic, strong) NSStatusItem *statusItem;
@property (nonatomic, strong) NSWindow *window;
@property (nonatomic, strong) WKWebView *webView;
@property (nonatomic, assign) BOOL isQuitting;
@property (nonatomic, assign) BOOL waitingForTerminateReply;
@end

// The management bridge exposed to the loaded page. Page script can ask for a
// management-scope read; Go attaches the gateway's management key as a standard
// Authorization header, and only the resulting status and body come back. The key
// exists in this process and in no HTTP route, tool, or browser storage.
static NSString *AMGNativeBridgeShim(void) {
    return
        @"(function () {"
        @"  if (window.amgNative) { return; }"
        @"  const pending = new Map();"
        @"  let seq = 0;"
        @"  window.__amgNativeResolve = function (envelope) {"
        @"    const settle = pending.get(envelope.id);"
        @"    if (!settle) { return; }"
        @"    pending.delete(envelope.id);"
        @"    settle({ status: envelope.status, body: envelope.body });"
        @"  };"
        @"  window.amgNative = {"
        @"    managementRequest: function (request) {"
        @"      return new Promise(function (resolve, reject) {"
        @"        const id = 'm' + (++seq);"
        @"        const timer = setTimeout(function () {"
        @"          if (pending.delete(id)) { reject(new Error('native bridge did not answer')); }"
        @"        }, 30000);"
        @"        pending.set(id, function (result) {"
        @"          clearTimeout(timer);"
        @"          resolve(result);"
        @"        });"
        @"        try {"
        @"          window.webkit.messageHandlers.amgNative.postMessage({"
        @"            id: id,"
        @"            method: (request && request.method) || 'GET',"
        @"            path: (request && request.path) || '',"
        @"            body: (request && request.body) || ''"
        @"          });"
        @"        } catch (err) {"
        @"          clearTimeout(timer);"
        @"          pending.delete(id);"
        @"          reject(err);"
        @"        }"
        @"      });"
        @"    }"
        @"  };"
        @"})();";
}

static NSString *AMGResolveAssetPath(NSString *subpath) {
    // 1. Try Main Bundle Resources
    NSBundle *bundle = [NSBundle mainBundle];
    NSString *inBundle = [bundle pathForResource:[subpath stringByDeletingPathExtension]
                                          ofType:[subpath pathExtension]];
    if (inBundle && [[NSFileManager defaultManager] fileExistsAtPath:inBundle]) {
        return inBundle;
    }
    NSString *bundleRes = [bundle resourcePath];
    if (bundleRes) {
        NSString *candidate = [bundleRes stringByAppendingPathComponent:subpath];
        if ([[NSFileManager defaultManager] fileExistsAtPath:candidate]) {
            return candidate;
        }
    }

    // 2. Try Relative to Executable
    NSString *exeDir = [[bundle executablePath] stringByDeletingLastPathComponent];
    if (exeDir) {
        NSString *candidate = [exeDir stringByAppendingPathComponent:subpath];
        if ([[NSFileManager defaultManager] fileExistsAtPath:candidate]) {
            return candidate;
        }
        NSString *resCandidate = [[exeDir stringByAppendingPathComponent:@"../Resources"] stringByAppendingPathComponent:subpath];
        if ([[NSFileManager defaultManager] fileExistsAtPath:resCandidate]) {
            return [resCandidate stringByStandardizingPath];
        }
    }

    // 3. Try Repo Root / Working Directory
    NSArray<NSString *> *startDirs = @[
        [[NSFileManager defaultManager] currentDirectoryPath] ?: @"",
        exeDir ?: @""
    ];
    for (NSString *start in startDirs) {
        if (start.length == 0) continue;
        NSString *dir = start;
        for (int i = 0; i < 8; i++) {
            NSString *candidate = [dir stringByAppendingPathComponent:subpath];
            if ([[NSFileManager defaultManager] fileExistsAtPath:candidate]) {
                return [candidate stringByStandardizingPath];
            }
            NSString *parent = [dir stringByDeletingLastPathComponent];
            if ([parent isEqualToString:dir]) break;
            dir = parent;
        }
    }
    return nil;
}

static void AMGConfigureApplicationIcons(NSStatusItem *statusItem) {
    // 1. Set Menu Bar Status Item Template Icon (Monochrome compact mark)
    if (statusItem && statusItem.button) {
        NSString *statusIconPath = AMGResolveAssetPath(@"web/brand/amg-status-template.png");
        if (!statusIconPath) {
            statusIconPath = AMGResolveAssetPath(@"amg-status-template.png");
        }
        if (statusIconPath) {
            NSImage *statusImg = [[NSImage alloc] initWithContentsOfFile:statusIconPath];
            if (statusImg) {
                [statusImg setSize:NSMakeSize(18, 18)];
                [statusImg setTemplate:YES];
                statusItem.button.image = statusImg;
                statusItem.button.imagePosition = NSImageLeading;
            }
        }
    }

    // 2. Set Application / Dock Icon (Full-color mark)
    // If launched as a loose binary, NSApp.applicationIconImage is not loaded from Info.plist.
    // We load AppIcon.icns or amg-mark.png so Dock and App Switcher display the full-color mark.
    NSString *appIconPath = AMGResolveAssetPath(@"web/brand/AppIcon.icns");
    if (!appIconPath) {
        appIconPath = AMGResolveAssetPath(@"AppIcon.icns");
    }
    if (!appIconPath) {
        appIconPath = AMGResolveAssetPath(@"web/brand/amg-mark.png");
    }
    if (!appIconPath) {
        appIconPath = AMGResolveAssetPath(@"amg-mark.png");
    }
    if (appIconPath) {
        NSImage *dockImg = [[NSImage alloc] initWithContentsOfFile:appIconPath];
        if (dockImg) {
            [NSApp setApplicationIconImage:dockImg];
        }
    }
}
@implementation AMGAppDelegate

- (void)applicationDidFinishLaunching:(NSNotification *)notification {
    [NSApp setActivationPolicy:NSApplicationActivationPolicyRegular];

    self.statusItem = [[NSStatusBar systemStatusBar] statusItemWithLength:NSVariableStatusItemLength];
    if (self.statusItem.button) {
        self.statusItem.button.title = @"AMG";
        [self.statusItem.button setAccessibilityIdentifier:@"amg.statusitem.button"];
        [self.statusItem.button setAccessibilityTitle:@"AMG"];
        [self.statusItem.button setAccessibilityLabel:@"AMG Status Item"];
    }

    AMGConfigureApplicationIcons(self.statusItem);

    NSMenu *menu = [[NSMenu alloc] initWithTitle:@"AMG"];
    [menu setAccessibilityIdentifier:@"amg.menu.main"];
    [menu setAccessibilityTitle:@"AMG Menu"];

    NSMenuItem *openItem = [[NSMenuItem alloc] initWithTitle:@"打开 AMG"
                                                      action:@selector(onOpenClicked:)
                                               keyEquivalent:@"o"];
    [openItem setTarget:self];
    [openItem setAccessibilityIdentifier:@"amg.menu.item.open"];
    [openItem setAccessibilityTitle:@"打开 AMG"];
    [menu addItem:openItem];

    [menu addItem:[NSMenuItem separatorItem]];

    NSMenuItem *reloadItem = [[NSMenuItem alloc] initWithTitle:@"重新加载"
                                                        action:@selector(onReloadClicked:)
                                                 keyEquivalent:@"r"];
    [reloadItem setTarget:self];
    [reloadItem setAccessibilityIdentifier:@"amg.menu.item.reload"];
    [reloadItem setAccessibilityTitle:@"重新加载"];
    [menu addItem:reloadItem];

    [menu addItem:[NSMenuItem separatorItem]];

    NSMenuItem *quitItem = [[NSMenuItem alloc] initWithTitle:@"退出 AMG"
                                                      action:@selector(onQuitClicked:)
                                               keyEquivalent:@"q"];
    [quitItem setTarget:self];
    [quitItem setAccessibilityIdentifier:@"amg.menu.item.quit"];
    [quitItem setAccessibilityTitle:@"退出 AMG"];
    [menu addItem:quitItem];

    self.statusItem.menu = menu;

    NSRect frame = NSMakeRect(0, 0, 1100, 750);
    NSWindowStyleMask styleMask = NSWindowStyleMaskTitled |
                                   NSWindowStyleMaskClosable |
                                   NSWindowStyleMaskMiniaturizable |
                                   NSWindowStyleMaskResizable;

    self.window = [[NSWindow alloc] initWithContentRect:frame
                                              styleMask:styleMask
                                                backing:NSBackingStoreBuffered
                                                  defer:NO];
    self.window.title = @"AMG";
    [self.window setMinSize:NSMakeSize(800, 500)];
    [self.window center];
    self.window.delegate = self;
    [self.window setAccessibilityIdentifier:@"amg.window.main"];
    [self.window setAccessibilityTitle:@"AMG"];

    WKWebViewConfiguration *config = [[WKWebViewConfiguration alloc] init];
    config.defaultWebpagePreferences.allowsContentJavaScript = YES;

    // Installed before the web view exists, so every navigation carries the bridge.
    WKUserContentController *contentController = [[WKUserContentController alloc] init];
    [contentController addScriptMessageHandler:self name:@"amgNative"];
    [contentController addUserScript:[[WKUserScript alloc] initWithSource:AMGNativeBridgeShim()
                                                             injectionTime:WKUserScriptInjectionTimeAtDocumentStart
                                                          forMainFrameOnly:YES]];
    config.userContentController = contentController;

    self.webView = [[WKWebView alloc] initWithFrame:[self.window.contentView bounds] configuration:config];
    self.webView.autoresizingMask = NSViewWidthSizable | NSViewHeightSizable;
    self.webView.navigationDelegate = self;
    [self.webView setAccessibilityIdentifier:@"amg.webview.main"];
    [self.webView setAccessibilityTitle:@"AMG Web View"];

    NSString *placeholderHTML =
        @"<!DOCTYPE html><html><head><meta charset='utf-8'>"
        @"<style>body{margin:0;display:flex;align-items:center;justify-content:center;height:100vh;"
        @"font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;"
        @"background:#0f172a;color:#94a3b8;user-select:none;}"
        @".box{text-align:center;padding:24px;border:1px solid #1e293b;border-radius:12px;background:#1e293b80;}"
        @"h1{font-size:22px;color:#f8fafc;margin:0 0 8px 0;letter-spacing:1px;}"
        @"p{margin:0;font-size:13px;color:#94a3b8;}"
        @"</style></head><body>"
        @"<div class='box'><h1>AMG</h1><p>正在启动本地网关...</p></div>"
        @"</body></html>";
    [self.webView loadHTMLString:placeholderHTML baseURL:nil];

    [self.window.contentView addSubview:self.webView];
    [self.window makeKeyAndOrderFront:nil];
    [NSApp activateIgnoringOtherApps:YES];
    goOnUIReady();
}

- (BOOL)windowShouldClose:(NSWindow *)sender {
    [sender orderOut:nil];
    goOnWindowClose();
    return NO;
}

- (void)onOpenClicked:(id)sender {
    [self.window makeKeyAndOrderFront:nil];
    [NSApp activateIgnoringOtherApps:YES];
    goOnMenuOpen();
}

- (void)onReloadClicked:(id)sender {
    [self.webView reload];
}

- (void)onQuitClicked:(id)sender {
    self.isQuitting = YES;
    goOnMenuQuit();
}

- (NSApplicationTerminateReply)applicationShouldTerminate:(NSApplication *)sender {
    if (self.isQuitting) {
        [[self.webView configuration].userContentController removeScriptMessageHandlerForName:@"amgNative"];
        return NSTerminateNow;
    }
    self.isQuitting = YES;
    self.waitingForTerminateReply = YES;
    goOnMenuQuit();
    return NSTerminateLater;
}

- (void)userContentController:(WKUserContentController *)userContentController didReceiveScriptMessage:(WKScriptMessage *)message {
    if (![message.name isEqualToString:@"amgNative"]) {
        return;
    }
    // The bridge is injected into every document, so the frame - not the payload -
    // decides whether this request may be served. Only the app's own top document,
    // sitting on the gateway this host launched, may ask for a credential reveal or
    // a resource close; an external document is refused here, before any management
    // call is made.
    WKFrameInfo *frame = message.frameInfo;
    if (frame == nil || !frame.isMainFrame || frame.securityOrigin == nil) {
        NSLog(@"[amg-mac] native bridge request refused: no trusted main frame");
        return;
    }
    WKSecurityOrigin *origin = frame.securityOrigin;
    NSString *actualOrigin = [NSString stringWithFormat:@"%@://%@:%ld", origin.protocol, origin.host, (long)origin.port];
    char *trustedRaw = goTrustedOrigin();
    NSString *trustedOrigin = trustedRaw ? [NSString stringWithUTF8String:trustedRaw] : @"";
    if (trustedRaw) {
        free(trustedRaw);
    }
    if ([trustedOrigin length] == 0 || ![actualOrigin isEqualToString:trustedOrigin]) {
        NSLog(@"[amg-mac] native bridge request refused: frame origin %@ is not the gateway document", actualOrigin);
        return;
    }
    NSDictionary *body = [message.body isKindOfClass:[NSDictionary class]] ? message.body : nil;
    if (!body) {
        return;
    }
    NSData *data = [NSJSONSerialization dataWithJSONObject:body options:0 error:NULL];
    if (!data) {
        return;
    }
    NSString *json = [[NSString alloc] initWithData:data encoding:NSUTF8StringEncoding];
    const char *utf8 = json.UTF8String;
    if (!utf8) {
        return;
    }
    goOnNativeRequest(strdup(utf8), strdup(actualOrigin.UTF8String));
}

- (void)webView:(WKWebView *)webView didFinishNavigation:(WKNavigation *)navigation {
    NSString *currentURL = webView.URL.absoluteString ?: @"";
    goOnNavigationFinished([currentURL UTF8String]);
}

- (void)webView:(WKWebView *)webView didFailNavigation:(WKNavigation *)navigation withError:(NSError *)error {
    NSString *currentURL = webView.URL.absoluteString ?: @"";
    NSString *errDesc = [error localizedDescription] ?: @"Navigation error";
    goOnNavigationFailed([currentURL UTF8String], [errDesc UTF8String]);
}

- (void)webView:(WKWebView *)webView didFailProvisionalNavigation:(WKNavigation *)navigation withError:(NSError *)error {
    NSString *currentURL = webView.URL.absoluteString ?: @"";
    NSString *errDesc = [error localizedDescription] ?: @"Provisional navigation error";
    goOnNavigationFailed([currentURL UTF8String], [errDesc UTF8String]);
}

@end

static AMGAppDelegate *g_appDelegate = nil;

void InitMacApp(void) {
    @autoreleasepool {
        [NSApplication sharedApplication];
        g_appDelegate = [[AMGAppDelegate alloc] init];
        [NSApp setDelegate:g_appDelegate];
    }
}

void RunMacApp(void) {
    @autoreleasepool {
        [NSApp run];
    }
}

void LoadTargetURL(const char *urlString) {
    if (!urlString) return;
    NSString *urlNS = [NSString stringWithUTF8String:urlString];
    dispatch_async(dispatch_get_main_queue(), ^{
        if (g_appDelegate && g_appDelegate.webView) {
            NSURL *url = [NSURL URLWithString:urlNS];
            if (url) {
                NSURLRequest *req = [NSURLRequest requestWithURL:url];
                [g_appDelegate.webView loadRequest:req];
            }
        }
    });
}

void LoadHTMLContent(const char *htmlString) {
    if (!htmlString) return;
    NSString *htmlNS = [NSString stringWithUTF8String:htmlString];
    dispatch_async(dispatch_get_main_queue(), ^{
        if (g_appDelegate && g_appDelegate.webView) {
            [g_appDelegate.webView loadHTMLString:htmlNS baseURL:nil];
        }
    });
}

void ShowMainWindow(void) {
    dispatch_async(dispatch_get_main_queue(), ^{
        if (g_appDelegate && g_appDelegate.window) {
            [g_appDelegate.window makeKeyAndOrderFront:nil];
            [NSApp activateIgnoringOtherApps:YES];
        }
    });
}

void TerminateMacApp(void) {
    dispatch_async(dispatch_get_main_queue(), ^{
        if (g_appDelegate) {
            g_appDelegate.isQuitting = YES;
            if (g_appDelegate.waitingForTerminateReply) {
                g_appDelegate.waitingForTerminateReply = NO;
                [NSApp replyToApplicationShouldTerminate:YES];
                return;
            }
        }
        [NSApp terminate:nil];
    });
}

void AMGResolveNativeRequest(const char *base64Envelope) {
    if (!base64Envelope) return;
    NSString *encoded = [NSString stringWithUTF8String:base64Envelope];
    dispatch_async(dispatch_get_main_queue(), ^{
        if (g_appDelegate && g_appDelegate.webView) {
            // The injected shim's resolve callback reads envelope.id, so the decoded
            // envelope must reach it as an object: a JSON string has no .id, which
            // leaves the page's pending request unsettled forever.
            NSString *js = [NSString stringWithFormat:
                @"window.__amgNativeResolve && window.__amgNativeResolve(JSON.parse(decodeURIComponent(escape(atob('%@')))));",
                encoded];
            [g_appDelegate.webView evaluateJavaScript:js completionHandler:nil];
        }
    });
}
