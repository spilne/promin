export interface ImageInfo {
  readonly mediaType: "image/png" | "image/jpeg" | "image/gif" | "image/webp";
  readonly width: number;
  readonly height: number;
}

/** Type and size of a picture from its first bytes, whatever its name says. */
export function readImageInfo(bytes: Uint8Array): ImageInfo | null {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const text = (from: number, to: number) => String.fromCharCode(...bytes.subarray(from, to));
  try {
    if (text(1, 4) === "PNG" && text(12, 16) === "IHDR") {
      return { mediaType: "image/png", width: view.getUint32(16), height: view.getUint32(20) };
    }
    if (text(0, 4) === "GIF8") {
      const [width, height] = [view.getUint16(6, true), view.getUint16(8, true)];
      return { mediaType: "image/gif", width, height };
    }
    if (text(0, 4) === "RIFF" && text(8, 12) === "WEBP") {
      return { mediaType: "image/webp", ...webpSize({ view, kind: text(12, 16) }) };
    }
    if (view.getUint16(0) === 0xffd8) return jpegInfo(view);
  } catch (error) {
    if (!(error instanceof RangeError)) throw error; // The file ends too early.
  }
  return null;
}

function webpSize(params: { view: DataView; kind: string }): { width: number; height: number } {
  const { view, kind } = params;
  if (kind === "VP8X") {
    const size = (at: number) => view.getUint16(at, true) + (view.getUint8(at + 2) << 16) + 1;
    return { width: size(24), height: size(27) };
  }
  if (kind === "VP8L") {
    const bits = view.getUint32(21, true);
    return { width: (bits & 0x3fff) + 1, height: ((bits >> 14) & 0x3fff) + 1 };
  }
  return { width: view.getUint16(26, true) & 0x3fff, height: view.getUint16(28, true) & 0x3fff };
}

function jpegInfo(view: DataView): ImageInfo | null {
  for (let at = 2; view.getUint8(at) === 0xff; ) {
    const marker = view.getUint8(at + 1);
    // The frame headers, without the tables that share their range.
    const isFrame = marker >= 0xc0 && marker <= 0xcf && ![0xc4, 0xc8, 0xcc].includes(marker);
    if (isFrame) {
      const [height, width] = [view.getUint16(at + 5), view.getUint16(at + 7)];
      return { mediaType: "image/jpeg", width, height };
    }
    at += marker === 0xff ? 1 : 2 + view.getUint16(at + 2);
  }
  return null;
}
