package main

import (
	"context"
	"fmt"
	"html"
	"sync"
	"time"
)

// App bridges Cocoa UI callbacks and the gateway child process lifecycle.
type App struct {
	logger  *Logger
	gateway *GatewayManager

	mu          sync.Mutex
	uiReady     bool
	loaded      bool
	pendingURL  string
	pendingHTML string

	quitOnce sync.Once
}

func NewApp(logger *Logger, gateway *GatewayManager) *App {
	a := &App{logger: logger, gateway: gateway}
	gApp = a
	return a
}

// onUIReady is called from the Cocoa delegate once the window and web view exist.
func (a *App) onUIReady() {
	a.mu.Lock()
	a.uiReady = true
	a.mu.Unlock()
	a.flushPending()
}

func (a *App) setTargetURL(url string) {
	a.mu.Lock()
	a.pendingURL = url
	a.pendingHTML = ""
	a.mu.Unlock()
	a.flushPending()
}

func (a *App) setErrorPage(title, details string) {
	a.mu.Lock()
	a.pendingHTML = errorPageHTML(title, details)
	a.pendingURL = ""
	a.mu.Unlock()
	a.flushPending()
}

func (a *App) flushPending() {
	a.mu.Lock()
	if !a.uiReady || a.loaded {
		a.mu.Unlock()
		return
	}
	url := a.pendingURL
	html := a.pendingHTML
	if url == "" && html == "" {
		a.mu.Unlock()
		return
	}
	a.loaded = true
	a.mu.Unlock()

	if url != "" {
		a.logger.Infof("loading %s", url)
		loadTargetURL(url)
		return
	}
	loadHTMLContent(html)
}

// StartServices launches the gateway and loads it once healthy.
func (a *App) StartServices(ctx context.Context) {
	go func() {
		if err := a.gateway.Start(); err != nil {
			a.logger.Errorf("gateway start failed: %v", err)
			a.setErrorPage("网关启动失败", fmt.Sprintf("无法启动 amg serve：%v", err))
			return
		}

		url, err := a.gateway.WaitForReady(ctx, 20*time.Second)
		if err != nil {
			a.logger.Errorf("gateway listen address unavailable: %v", err)
			a.setErrorPage("网关未就绪", err.Error())
			return
		}

		if err := a.gateway.WaitForHealthy(ctx, url, 30*time.Second); err != nil {
			a.logger.Errorf("gateway health probe failed: %v", err)
			a.setErrorPage("网关健康检查失败", err.Error())
			return
		}

		a.setTargetURL(url)
	}()
}

func (a *App) onMenuOpen() {
	a.logger.Infof("menu: open")
	showMainWindow()
}

func (a *App) onMenuQuit() {
	a.logger.Infof("menu: quit")
	go a.Quit()
}

func (a *App) onWindowClose() {
	a.logger.Infof("window hidden; app stays resident")
}

func (a *App) onNavigationFinished(url string) {
	a.logger.Infof("navigation finished url=%s", url)
}

func (a *App) onNavigationFailed(url, message string) {
	a.logger.Errorf("navigation failed url=%s err=%s", url, message)
}

// Quit stops the gateway child process and only then terminates the UI.
func (a *App) Quit() {
	a.quitOnce.Do(func() {
		if a.gateway != nil {
			if err := a.gateway.Stop(); err != nil {
				a.logger.Errorf("gateway stop: %v", err)
			}
		}
		terminateMacApp()
		_ = a.logger.Close()
	})
}

func errorPageHTML(title, details string) string {
	return fmt.Sprintf(`<!DOCTYPE html><html><head><meta charset="utf-8">
<style>
body { margin:0; display:flex; align-items:center; justify-content:center; height:100vh;
  font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
  background:#0f172a; color:#cbd5e1; }
.card { background:#1e293b; border:1px solid #ef444480; border-radius:12px; padding:28px; max-width:540px; }
h2 { color:#f87171; margin:0 0 10px 0; font-size:18px; }
p { margin:0 0 14px 0; font-size:13px; line-height:1.6; color:#94a3b8; }
.details { background:#0f172a; border-radius:6px; padding:10px; font-family:monospace; font-size:12px;
  color:#e2e8f0; word-break:break-all; }
</style></head><body>
<div class="card"><h2>%s</h2><p>详见数据目录下 logs/amg-mac.log。</p>
<div class="details">%s</div></div></body></html>`, html.EscapeString(title), html.EscapeString(details))
}
