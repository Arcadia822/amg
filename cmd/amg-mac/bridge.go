package main

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#cgo LDFLAGS: -framework Cocoa -framework WebKit
#include "mac_host.h"
#include <stdlib.h>
*/
import "C"
import (
	"encoding/base64"
	"unsafe"
)

var gApp *App

//export goOnUIReady
func goOnUIReady() {
	if gApp != nil {
		gApp.onUIReady()
	}
}


//export goOnMenuOpen
func goOnMenuOpen() {
	if gApp != nil {
		gApp.onMenuOpen()
	}
}

//export goOnMenuQuit
func goOnMenuQuit() {
	if gApp != nil {
		gApp.onMenuQuit()
	}
}

//export goOnWindowClose
func goOnWindowClose() {
	if gApp != nil {
		gApp.onWindowClose()
	}
}

//export goOnNavigationFinished
func goOnNavigationFinished(urlStr *C.char) {
	if gApp != nil {
		url := C.GoString(urlStr)
		gApp.onNavigationFinished(url)
	}
}

//export goOnNavigationFailed
func goOnNavigationFailed(urlStr *C.char, errStr *C.char) {
	if gApp != nil {
		url := C.GoString(urlStr)
		err := C.GoString(errStr)
		gApp.onNavigationFailed(url, err)
	}
}

func initMacApp() {
	C.InitMacApp()
}

func runMacApp() {
	C.RunMacApp()
}

func loadTargetURL(url string) {
	cURL := C.CString(url)
	defer C.free(unsafe.Pointer(cURL))
	C.LoadTargetURL(cURL)
}

func loadHTMLContent(html string) {
	cHTML := C.CString(html)
	defer C.free(unsafe.Pointer(cHTML))
	C.LoadHTMLContent(cHTML)
}

func showMainWindow() {
	C.ShowMainWindow()
}

func terminateMacApp() {
	C.TerminateMacApp()
}

// goOnNativeRequest receives one page-bridge request together with the origin the
// native frame actually reported. The Cocoa side calls this on the main thread and
// hands over strdup'ed JSON copies, so Go owns and frees those copies and answers
// from its own goroutine: a management call must never block AppKit. The origin
// travels beside the payload, never inside it, because a document only ever states
// its own claims about itself.
//
//export goOnNativeRequest
func goOnNativeRequest(payload *C.char, frameOrigin *C.char) {
	if payload == nil {
		return
	}
	raw := C.GoString(payload)
	C.free(unsafe.Pointer(payload))
	origin := ""
	if frameOrigin != nil {
		origin = C.GoString(frameOrigin)
		C.free(unsafe.Pointer(frameOrigin))
	}
	if gApp != nil {
		go gApp.onNativeRequest(raw, origin)
	}
}

// goTrustedOrigin hands the Cocoa side the one document origin the management bridge
// may serve, so the frame check happens where the frame metadata is available. An
// empty value means the gateway address is not known yet and the bridge must refuse
// every request. The caller frees the returned string.
//
//export goTrustedOrigin
func goTrustedOrigin() *C.char {
	if gApp == nil {
		return C.CString("")
	}
	return C.CString(gApp.trustedOrigin())
}

// resolveNativeRequest hands one management envelope back to the page. The envelope
// is base64-encoded so the Cocoa side can embed it in JavaScript without escaping.
func resolveNativeRequest(envelope string) {
	encoded := C.CString(base64.StdEncoding.EncodeToString([]byte(envelope)))
	defer C.free(unsafe.Pointer(encoded))
	C.AMGResolveNativeRequest(encoded)
}
