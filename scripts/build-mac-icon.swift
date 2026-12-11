import Foundation
import CoreGraphics
import ImageIO
import UniformTypeIdentifiers

let dinosaur = [
    ".............##########.",
    "............############",
    "............##..########",
    "............############",
    "............############",
    "............############",
    "............######......",
    "............######......",
    "............##########..",
    "#..........######.......",
    "#........########.......",
    "#........########.......",
    "###....##########.#.....",
    "####..###########.##....",
    "#################.......",
    "#################.......",
    ".################.......",
    "..##############........",
    "...#############........",
    "....##########..........",
    ".....########...........",
    "......####.##...........",
    "......####.##...........",
    "......##....#...........",
    "......#.....#...........",
    "......##....##..........",
]

func color(_ hex: UInt32) -> CGColor {
    CGColor(red: CGFloat((hex >> 16) & 255) / 255, green: CGFloat((hex >> 8) & 255) / 255,
            blue: CGFloat(hex & 255) / 255, alpha: 1)
}

func writeIcon(_ size: Int, to url: URL) {
    let ctx = CGContext(data: nil, width: size, height: size, bitsPerComponent: 8,
                        bytesPerRow: size * 4, space: CGColorSpace(name: CGColorSpace.sRGB)!,
                        bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue)!
    let scale = CGFloat(size) / 1024
    ctx.scaleBy(x: scale, y: scale)
    let tile = CGPath(roundedRect: CGRect(x: 101, y: 101, width: 822, height: 822),
                      cornerWidth: 190, cornerHeight: 190, transform: nil)
    ctx.saveGState()
    ctx.setShadow(offset: CGSize(width: 0, height: -14), blur: 26, color: CGColor(gray: 0, alpha: 0.25))
    ctx.setFillColor(color(0xffe2ca))
    ctx.addPath(tile)
    ctx.fillPath()
    ctx.restoreGState()
    ctx.saveGState()
    ctx.addPath(tile)
    ctx.clip()
    let gradient = CGGradient(colorsSpace: CGColorSpace(name: CGColorSpace.sRGB),
                              colors: [color(0xfff5e9), color(0xffd5b3)] as CFArray, locations: [0, 1])!
    ctx.drawLinearGradient(gradient, start: CGPoint(x: 130, y: 910), end: CGPoint(x: 900, y: 120), options: [])
    ctx.restoreGState()
    ctx.addPath(tile)
    ctx.setStrokeColor(color(0xeebf98))
    ctx.setLineWidth(4)
    ctx.strokePath()

    let pixel: CGFloat = 24
    ctx.setFillColor(color(0xf26b1d))
    for (rowIndex, row) in dinosaur.reversed().enumerated() {
        for (columnIndex, value) in row.enumerated() where value == "#" {
            ctx.addRect(CGRect(x: 224 + CGFloat(columnIndex) * pixel, y: 200 + CGFloat(rowIndex) * pixel,
                               width: pixel, height: pixel))
        }
    }
    ctx.fillPath()
    let output = CGImageDestinationCreateWithURL(url as CFURL, UTType.png.identifier as CFString, 1, nil)!
    CGImageDestinationAddImage(output, ctx.makeImage()!, nil)
    precondition(CGImageDestinationFinalize(output))
}

let files = FileManager.default
let tmp = files.temporaryDirectory.appendingPathComponent(UUID().uuidString, isDirectory: true)
let iconset = tmp.appendingPathComponent("Zrouter.iconset", isDirectory: true)
try files.createDirectory(at: iconset, withIntermediateDirectories: true)
defer { try? files.removeItem(at: tmp) }
for size in [16, 32, 128, 256, 512] {
    let name = "icon_\(size)x\(size)"
    writeIcon(size, to: iconset.appendingPathComponent(name + ".png"))
    writeIcon(size * 2, to: iconset.appendingPathComponent(name + "@2x.png"))
}
let icons = URL(fileURLWithPath: "src-tauri/icons", isDirectory: true)
let command = Process()
command.executableURL = URL(fileURLWithPath: "/usr/bin/iconutil")
command.arguments = ["-c", "icns", iconset.path, "-o", icons.appendingPathComponent("icon.icns").path]
try command.run()
command.waitUntilExit()
precondition(command.terminationStatus == 0)
writeIcon(1024, to: icons.appendingPathComponent("icon.png"))
