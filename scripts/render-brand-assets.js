// Generates PNG and ICNS brand assets from approved canonical SVGs in web/brand.
// Requirements: macOS with iconutil and sips (or swift/Cocoa).
const fs = require('fs');
const path = require('path');
const { execSync } = require('child_process');

const repoRoot = path.resolve(__dirname, '..');
const webBrand = path.join(repoRoot, 'web', 'brand');
const svgFullColor = path.join(webBrand, 'amg-mark.svg');
const svgMicroMono = path.join(webBrand, 'amg-mark-micro-mono.svg');

if (!fs.existsSync(svgFullColor) || !fs.existsSync(svgMicroMono)) {
  console.error('Source SVGs missing in web/brand');
  process.exit(1);
}

// Swift rendering script that uses macOS native WebKit/NSImage to render vector SVG to crisp bitmap PNGs
const swiftRenderScript = `
import Cocoa
import WebKit

guard CommandLine.arguments.count >= 5 else {
    fputs("Usage: swift render.swift <svgPath> <outPngPath> <width> <height>\\n", stderr)
    exit(1)
}

let svgPath = CommandLine.arguments[1]
let outPngPath = CommandLine.arguments[2]
guard let width = Double(CommandLine.arguments[3]),
      let height = Double(CommandLine.arguments[4]) else {
    fputs("Invalid dimensions\\n", stderr)
    exit(1)
}

let svgURL = URL(fileURLWithPath: svgPath)
guard let svgData = try? Data(contentsOf: svgURL) else {
    fputs("Failed to read SVG file\\n", stderr)
    exit(1)
}

let targetSize = NSSize(width: width, height: height)

class RenderDelegate: NSObject, WKNavigationDelegate {
    let targetSize: NSSize
    let outPath: String
    var webView: WKWebView?

    init(targetSize: NSSize, outPath: String) {
        self.targetSize = targetSize
        self.outPath = outPath
        super.init()
    }

    func render(svgData: Data) {
        let config = WKWebViewConfiguration()
        let frame = NSRect(origin: .zero, size: targetSize)
        let wv = WKWebView(frame: frame, configuration: config)
        wv.navigationDelegate = self
        self.webView = wv

        let b64 = svgData.base64EncodedString()
        let isTemplate = URL(fileURLWithPath: svgPath).lastPathComponent.contains("mono")
        let iconStyle = isTemplate ? "" : "body:before{content:'';position:absolute;inset:10%;border-radius:22%;background:#080B11;}img{position:absolute;left:10%;top:10%;width:80%;height:80%;}"
        let html = """
        <!DOCTYPE html>
        <html>
        <head><style>html,body{margin:0;padding:0;overflow:hidden;background:transparent;width:100%;height:100%;}\\(iconStyle)</style></head>
        <body>
          <img src="data:image/svg+xml;base64,\\(b64)" width="\\(Int(targetSize.width))" height="\\(Int(targetSize.height))" style="display:block;"/>
        </body>
        </html>
        """
        wv.loadHTMLString(html, baseURL: nil)
    }

    func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
        let conf = WKSnapshotConfiguration()
        conf.snapshotWidth = NSNumber(value: Double(targetSize.width))
        webView.takeSnapshot(with: conf) { image, error in
            guard let image = image else {
                fputs("Snapshot error: \\(String(describing: error))\\n", stderr)
                exit(1)
            }
            guard let tiffData = image.tiffRepresentation,
                  let bitmap = NSBitmapImageRep(data: tiffData),
                  let pngData = bitmap.representation(using: .png, properties: [:]) else {
                fputs("PNG conversion failed\\n", stderr)
                exit(1)
            }
            do {
                try pngData.write(to: URL(fileURLWithPath: self.outPath))
                CFRunLoopStop(CFRunLoopGetMain())
            } catch {
                fputs("Write error: \\(error)\\n", stderr)
                exit(1)
            }
        }
    }

    func webView(_ webView: WKWebView, didFail navigation: WKNavigation!, withError error: Error) {
        fputs("Navigation failed: \\(error)\\n", stderr)
        exit(1)
    }
}

let delegate = RenderDelegate(targetSize: targetSize, outPath: outPngPath)
delegate.render(svgData: svgData)
CFRunLoopRun()
`;

const tempSwift = path.join('/tmp', 'amg_render_svg.swift');
fs.writeFileSync(tempSwift, swiftRenderScript);

function render(svgPath, outPngPath, width, height) {
  execSync(`swift "${tempSwift}" "${svgPath}" "${outPngPath}" ${width} ${height}`, { stdio: 'inherit' });
}

console.log('==> Rendering iconset for AppIcon.icns...');
const iconsetDir = path.join('/tmp', 'AMG_AppIcon.iconset');
fs.mkdirSync(iconsetDir, { recursive: true });

const appIconSizes = [
  { name: 'icon_16x16.png', size: 16 },
  { name: 'icon_16x16@2x.png', size: 32 },
  { name: 'icon_32x32.png', size: 32 },
  { name: 'icon_32x32@2x.png', size: 64 },
  { name: 'icon_128x128.png', size: 128 },
  { name: 'icon_128x128@2x.png', size: 256 },
  { name: 'icon_256x256.png', size: 256 },
  { name: 'icon_256x256@2x.png', size: 512 },
  { name: 'icon_512x512.png', size: 512 },
  { name: 'icon_512x512@2x.png', size: 1024 },
];

for (const icon of appIconSizes) {
  render(svgFullColor, path.join(iconsetDir, icon.name), icon.size, icon.size);
}

const icnsDest = path.join(webBrand, 'AppIcon.icns');
console.log(`==> Compiling ${icnsDest}...`);
execSync(`iconutil -c icns "${iconsetDir}" -o "${icnsDest}"`);

console.log('==> Rendering Dock/App direct PNGs...');
const dockSizes = [32, 64, 128, 256, 512];
for (const s of dockSizes) {
  render(svgFullColor, path.join(webBrand, `amg-mark-${s}.png`), s, s);
}
fs.copyFileSync(path.join(webBrand, 'amg-mark-512.png'), path.join(webBrand, 'amg-mark.png'));

console.log('==> Rendering status bar templates...');
render(svgMicroMono, path.join(webBrand, 'amg-status-template.png'), 16, 16);
render(svgMicroMono, path.join(webBrand, 'amg-status-template@2x.png'), 32, 32);

console.log('==> All brand assets successfully rendered to web/brand:');
console.log(`    - ${icnsDest}`);
console.log(`    - amg-mark.png, amg-mark-*.png`);
console.log(`    - amg-status-template.png, amg-status-template@2x.png`);
