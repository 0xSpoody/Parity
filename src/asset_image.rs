use std::{fs, io::Cursor, path::Path};

use anyhow::{Result, bail, ensure};
use image::{
    ImageDecoder, ImageFormat, ImageReader, RgbaImage,
    codecs::{
        png::PngDecoder,
        webp::{WebPDecoder, WebPEncoder},
    },
    imageops,
};
use resvg::{tiny_skia, usvg};

use parity_db::assets::{MAX_INPUT, MAX_RENDITION, SIZES};

const INNER: u32 = 224;
const DIMENSION: u32 = 2048;

fn dimensions(width: u32, height: u32, min_long: u32) -> Result<()> {
    let (short, long) = (width.min(height), width.max(height));
    ensure!(
        short >= 28 && long >= min_long && long <= DIMENSION && long <= short * 8,
        "unsuitable dimensions or aspect ratio"
    );
    Ok(())
}

fn vector(input: &[u8]) -> Result<(RgbaImage, u32, u32)> {
    ensure!(input.len() <= 128 * 1024, "SVG input bound");
    let xml = roxmltree::Document::parse(std::str::from_utf8(input)?)?;
    let root = xml.root_element();
    let namespace = "http://www.w3.org/2000/svg";
    ensure!(root.has_tag_name((namespace, "svg")), "expected SVG root");
    let elements = [
        "svg",
        "g",
        "defs",
        "path",
        "rect",
        "circle",
        "ellipse",
        "polygon",
        "polyline",
        "line",
        "linearGradient",
        "radialGradient",
        "stop",
        "clipPath",
        "title",
        "desc",
    ];
    let mut count = 0;
    for node in root.descendants().filter(roxmltree::Node::is_element) {
        count += 1;
        ensure!(
            count <= 2048 && node.ancestors().take(33).count() < 33,
            "SVG complexity bound"
        );
        ensure!(
            node.tag_name().namespace() == Some(namespace)
                && elements.contains(&node.tag_name().name()),
            "unsupported SVG element"
        );
        for attr in node.attributes() {
            let name = attr.name();
            let value = attr.value();
            ensure!(
                attr.namespace().is_none()
                    && !name.starts_with("on")
                    && !matches!(name, "href" | "style" | "filter" | "mask" | "class"),
                "unsupported SVG attribute"
            );
            if value.contains("url(") || value.contains('\\') {
                ensure!(
                    matches!(name, "fill" | "stroke" | "clip-path")
                        && value
                            .strip_prefix("url(#")
                            .and_then(|value| value.strip_suffix(')'))
                            .is_some_and(|id| !id.is_empty()
                                && id.len() <= 64
                                && id
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')),
                    "external or invalid SVG paint reference"
                );
            }
        }
    }
    let mut options = usvg::Options::default();
    options.image_href_resolver.resolve_data = Box::new(|_, _, _| None);
    options.image_href_resolver.resolve_string = Box::new(|_, _| None);
    let tree = usvg::Tree::from_data(input, &options)?;
    let width = tree.size().width().ceil() as u32;
    let height = tree.size().height().ceil() as u32;
    dimensions(width, height, 28)?;
    let scale = INNER as f32 / tree.size().width().max(tree.size().height());
    let mut canvas = tiny_skia::Pixmap::new(INNER, INNER).unwrap();
    let x = (INNER as f32 - tree.size().width() * scale) / 2.0;
    let y = (INNER as f32 - tree.size().height() * scale) / 2.0;
    resvg::render(
        &tree,
        tiny_skia::Transform::from_row(scale, 0.0, 0.0, scale, x, y),
        &mut canvas.as_mut(),
    );
    let pixels = canvas
        .pixels()
        .iter()
        .flat_map(|p| {
            let p = p.demultiply();
            [p.red(), p.green(), p.blue(), p.alpha()]
        })
        .collect();
    Ok((
        RgbaImage::from_raw(INNER, INNER, pixels).unwrap(),
        width,
        height,
    ))
}

fn raster(input: &[u8], format: ImageFormat) -> Result<(RgbaImage, u32, u32)> {
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(DIMENSION);
    limits.max_image_height = Some(DIMENSION);
    limits.max_alloc = Some(32 * 1024 * 1024);
    match format {
        ImageFormat::Png => ensure!(
            !PngDecoder::with_limits(Cursor::new(input), limits.clone())?.is_apng()?,
            "animated PNG"
        ),
        ImageFormat::WebP => ensure!(
            !WebPDecoder::new(Cursor::new(input))?.has_animation(),
            "animated WebP"
        ),
        ImageFormat::Jpeg => (),
        _ => bail!("unsupported artwork format"),
    }
    let mut reader = ImageReader::with_format(Cursor::new(input), format);
    reader.limits(limits);
    let decoder = reader.into_decoder()?;
    let (w, h) = decoder.dimensions();
    dimensions(w, h, INNER)?;
    ensure!(
        u64::from(w) * u64::from(h) <= 2_500_000,
        "pixel count bound"
    );
    Ok((
        image::DynamicImage::from_decoder(decoder)?.into_rgba8(),
        w,
        h,
    ))
}

pub fn render(input: &[u8], target: &Path) -> Result<(String, u32, u32)> {
    ensure!(
        !input.is_empty() && input.len() <= MAX_INPUT,
        "artwork file bound"
    );
    let (image, w, h, format) = match image::guess_format(input) {
        Ok(format) => {
            let (image, w, h) = raster(input, format)?;
            (image, w, h, format.extensions_str()[0])
        }
        Err(_) => {
            let (image, w, h) = vector(input)?;
            (image, w, h, "svg")
        }
    };
    ensure!(
        image.pixels().any(|p| p.0[3] >= 16)
            && image.pixels().any(|p| *p != *image.get_pixel(0, 0)),
        "empty or uniform artwork"
    );
    for size in SIZES.map(u32::from) {
        let max = size * 7 / 8;
        let (w, h) = image.dimensions();
        let scale = w.max(h);
        let art = imageops::resize(
            &image,
            (w * max / scale).max(1),
            (h * max / scale).max(1),
            imageops::FilterType::Lanczos3,
        );
        let mut canvas = RgbaImage::new(size, size);
        imageops::replace(
            &mut canvas,
            &art,
            i64::from((size - art.width()) / 2),
            i64::from((size - art.height()) / 2),
        );
        let mut bytes = Vec::new();
        WebPEncoder::new_lossless(&mut bytes).encode(
            canvas.as_raw(),
            size,
            size,
            image::ExtendedColorType::Rgba8,
        )?;
        ensure!(bytes.len() as u64 <= MAX_RENDITION, "rendition byte bound");
        fs::write(target.join(format!("{size}.webp")), bytes)?;
    }
    Ok((format.into(), w, h))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_svg_accepts_static_geometry_exactly() {
        let temp = tempfile::tempdir().unwrap();
        let source = br##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 128"><rect x="8" y="16" width="240" height="96" fill="#235ba9"/></svg>"##;
        assert_eq!(
            render(source, temp.path()).unwrap(),
            ("svg".into(), 256, 128)
        );
        for size in SIZES.map(u32::from) {
            let bytes = fs::read(temp.path().join(format!("{size}.webp"))).unwrap();
            let image = image::load_from_memory(&bytes).unwrap().into_rgba8();
            assert_eq!(image.dimensions(), (size, size));
            assert_eq!(image.get_pixel(0, 0).0[3], 0);
            assert_eq!(image.get_pixel(size / 2, size / 2).0, [35, 91, 169, 255]);
        }
    }

    #[test]
    fn unsupported_svg_features_never_load_resources() {
        let temp = tempfile::tempdir().unwrap();
        for body in [
            "<image href='file:///private.png'/>",
            "<script>void(0)</script>",
            "<rect style='fill:url(https://example.test/x)'/>",
            "<rect fill='url(https://example.test/x)'/>",
            "<foreignObject/>",
            "<rect onload='void(0)'/>",
            "",
        ] {
            let source = format!(
                "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 256 128'>{body}</svg>"
            );
            assert!(
                render(source.as_bytes(), temp.path()).is_err(),
                "accepted {body}"
            );
        }
        assert!(render(b"<!DOCTYPE svg [<!ENTITY oversized 'x'>]><svg xmlns='http://www.w3.org/2000/svg'/>",temp.path()).is_err());
        assert!(render(&vec![0; MAX_INPUT + 1], temp.path()).is_err());
    }
}
