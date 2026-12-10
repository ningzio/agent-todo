"""Browser acceptance coverage for inline attachment previews.

Run with: uv run --with playwright python tests/browser_attachment_preview.py
"""
from __future__ import annotations

import argparse
import base64
import io
import wave
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from browser_event_pagination import local_hub
from shared.models import AttachmentUpload, TaskCreate


PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
WEBM = base64.b64decode(
    "GkXfo59ChoEBQveBAULygQRC84EIQoKEd2VibUKHgQJChYECGFOAZwEAAAAAAAVMEU2bdLpNu4tTq4QVSalmU6yBoU27i1OrhBZU"
    "rmtTrIHYTbuMU6uEElTDZ1OsggEfTbuMU6uEHFO7a1OsggU27AEAAAAAAABZAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAVSalmsirXsYMPQkBNgI1M"
    "YXZmNjAuMTYuMTAwV0GNTGF2ZjYwLjE2LjEwMESJiECPQAAAAAAAFlSua8KuAQAAAAAAADnXgQFzxYg2kSPKuqOXyZyBACK1nIN1"
    "bmSIgQCGhVZfVlA4g4EBI+ODhAJiWgDgirCCAUC6gbSagQISVMNn/HNzoGPAgGfImkWjh0VOQ09ERVJEh41MYXZmNjAuMTYuMTAw"
    "c3PWY8CLY8WINpEjyrqjl8lnyKFFo4dFTkNPREVSRIeUTGF2YzYwLjMxLjEwMiBsaWJ2cHhnyKFFo4hEVVJBVElPTkSHkzAwOjAw"
    "OjAxLjAwMDAwMDAwMAAfQ7Z1Q5DngQCjQKSBAACAkA8AnQEqQAG0AABHCIWFiIWEiAICAnWqA/gCBoaE9waBZJ9r25snOHsnOHsn"
    "OHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsnOHsn"
    "OHsnOHsnOHsnOHsnLgD++jPL/7Us/aln7Us/7Us/+xm/Rm/Rm/rKAKOdgQAoALECAA8R/AAYABhYL/QAJECAInzjnDCZgACjnYEA"
    "UACxAgAPEBAAGAAYWC/0AAiABDNfrXJPlYAAo52BAHgAsQIADxAQABgAGFgv9AAIgAQzX61yT5WAAKOdgQCgALECAA8QEAAYABhY"
    "L/QACIAEM1+tck+VgACjnYEAyACxAgAPEBAAGAAYWC/0AAiABDNfrXJPlYAAo52BAPAAsQIADxAQABgAGFgv9AAIgAQzX61yT5WA"
    "AKOcgQEYAJECAA8QvBRgAGFgv9AAIgAQzX61yT5WAKOdgQFAALECAA8QEAAYABhYL/QACIAEM1+tck+VgACjnYEBaACxAgAPEBAA"
    "GAAYWC/0AAiABDNfrXJPlYAAo52BAZAAsQIADxAQABgAGFgv9AAIgAQzX61yT5WAAKOdgQG4ALECAA8QEAAYABhYL/QACIAEM1+t"
    "ck+VgACjnYEB4ACxAgAPEBAAGAAYWC/0AAiABDNfrXJPlYAAo52BAggAsQIADxAQABgAGFgv9AAIgAQzX61yT5WAAKOdgQIwALEC"
    "AA8QEAAYABhYL/QACIAEM1+tck+VgACjnYECWACxAgAPEBAAGAAYWC/0AAiABDNfrXJPlYAAo52BAoAAsQIADxAQABgAGFgv9AAI"
    "gAQzX61yT5WAAKOdgQKoALECAA8QEAAYABhYL/QACIAEM1+tck+VgACjnIEC0ACRAgAPEBAUYABhYL/QACIAEM1+tck+VgCjnYEC"
    "+ACxAgAPEBAAGAAYWC/0AAiABDNfrXJPlYAAo52BAyAAsQIADxAQABgAGFgv9AAIgAQzX61yT5WAAKOdgQNIALECAA8QEAAYABhY"
    "L/QACIAEM1+tck+VgACjnYEDcACxAgAPEBAAGAAYWC/0AAiABDNfrXJPlYAAo52BA5gAsQIADxAQABgAGFgv9AAIgAQzX61yT5WA"
    "AKOdgQPAALECAA8QEAAYABhYL/QACIAEM1+tck+VgAAcU7trkbuPs4EAt4r3gQHxggGg8IED"
)


def pdf_fixture():
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    stream = b"BT /F1 18 Tf 20 100 Td (Preview fixture) Tj ET\n"
    objects.append(b"<< /Length " + str(len(stream)).encode() + b" >>\nstream\n" + stream + b"endstream")
    output = bytearray(b"%PDF-1.4\n%fixture\n")
    offsets = [0]
    for number, body in enumerate(objects, start=1):
        offsets.append(len(output))
        output.extend(f"{number} 0 obj\n".encode() + body + b"\nendobj\n")
    xref = len(output)
    output.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode())
    for offset in offsets[1:]:
        output.extend(f"{offset:010} 00000 n \n".encode())
    output.extend(f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode())
    return bytes(output)


def wav_fixture():
    output = io.BytesIO()
    with wave.open(output, "wb") as stream:
        stream.setnchannels(1)
        stream.setsampwidth(2)
        stream.setframerate(8000)
        stream.writeframes(b"\0\0" * 8000)
    return output.getvalue()


def upload(engine, task_id: str, name: str, data: bytes, media_type: str):
    return engine.upload_attachment(task_id, AttachmentUpload(
        filename=name, content_base64=base64.b64encode(data).decode(), media_type=media_type,
    ))


def check(page, url: str, output: Path):
    # Establish the session before loading the app; otherwise the initial
    # unauthenticated overview request is reported as a console error.
    assert page.request.post(url + "/api/auth/login", data={"token": "pagination-fixture"}).ok
    page.goto(url)
    expect(page.locator(".workspace")).to_be_visible()


def main(output: Path):
    output.mkdir(parents=True, exist_ok=True)
    with local_hub() as (app, url), sync_playwright() as playwright:
        engine = app.state.engine
        task = engine.create_task(TaskCreate(title="附件在线预览验收"))
        engine.claim("browser-preview", ["codex"])
        tid = task["id"]
        attachments = {
            "image": upload(engine, tid, "screenshot.png", PNG, "image/png"),
            "pdf": upload(engine, tid, "report.pdf", pdf_fixture(), "application/pdf"),
            "html": upload(engine, tid, "design.html", """<!doctype html><meta charset="utf-8"><h1>隔离稿</h1><script>
const result = {};
for (const [name, probe] of Object.entries({dom: () => parent.document.body,
    cookie: () => document.cookie, storage: () => localStorage.getItem('dashboard-marker')})) {
  try { probe(); result[name] = 'reached'; } catch { result[name] = 'blocked'; }
}
parent.postMessage(result, '*');
</script>""".encode(), "text/html"),
            "svg": upload(engine, tid, "icon.svg", b'<svg xmlns="http://www.w3.org/2000/svg"><script>parent.document.body.dataset.svgTouched="yes"</script><rect width="1" height="1"/></svg>', "image/svg+xml"),
            "md": upload(engine, tid, "unsafe.md", b"# Research note\n\n<script>alert(1)</script>", "text/markdown"),
            "json": upload(engine, tid, "unsafe.json", b'{"payload":"<script>alert(1)</script>"}', "application/json"),
            "log": upload(engine, tid, "unsafe.log", b"<script>alert(1)</script>\nplain log", "text/plain"),
            "audio": upload(engine, tid, "voice.wav", wav_fixture(), "audio/wav"),
            "video": upload(engine, tid, "clip.webm", WEBM, "video/webm"),
            "zip": upload(engine, tid, "archive.zip", b"PK\x03\x04fixture", "application/zip"),
        }
        with playwright.chromium.launch(headless=True) as browser:
            page = browser.new_page(viewport={"width": 1440, "height": 960})
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.on("console", lambda message: errors.append(message.text) if message.type == "error" else None)
            check(page, url, output)
            page.evaluate("id => showDetail(id)", tid)
            page.evaluate("window.__previewMessages = []; window.addEventListener('message', e => window.__previewMessages.push(e.data))")
            assert page.evaluate("url => fetch(url, {credentials: 'same-origin'}).then(r => r.status)", f"/api/ui/tasks/{tid}/attachments/{attachments['pdf']['id']}?preview=1") == 200
            expect(page.locator("#detail-attachments")).to_contain_text("screenshot.png")
            expect(page.locator(".attachment-list > li")).to_have_count(6)
            page.locator("#attachments-more").click()
            expect(page.locator(".attachment-list > li")).to_have_count(10)

            def open_preview(key: str):
                trigger = page.locator(f"#preview-{attachments[key]['id']}")
                trigger.click()
                expect(page.locator("#lightbox")).to_be_visible()
                expect(page.locator("#lightbox")).to_have_attribute("aria-modal", "true")
                assert page.locator("[data-background]").evaluate_all("els => els.every(el => el.inert)")
                expect(page.locator(".drawer")).to_have_attribute("inert", "")
                expect(page.locator("#preview-download")).to_have_attribute("href", f"/api/ui/tasks/{tid}/attachments/{attachments[key]['id']}")
                return trigger

            async_responses = {}
            for key, expected_type in {
                "image": "image/png", "pdf": "application/pdf", "html": "text/html; charset=utf-8",
                "svg": "image/svg+xml", "md": "text/markdown; charset=utf-8", "json": "application/json",
                "log": "text/plain; charset=utf-8", "audio": "audio/wav", "video": "video/webm",
            }.items():
                response = page.evaluate("url => fetch(url, {credentials: 'same-origin'}).then(async r => ({status:r.status, headers:Object.fromEntries(r.headers), body: await r.arrayBuffer()}))", f"/api/ui/tasks/{tid}/attachments/{attachments[key]['id']}?preview=1")
                assert response["status"] == 200, (key, response)
                assert response["headers"]["content-type"] == expected_type, (key, response)
                assert response["headers"]["content-disposition"].startswith("inline;"), (key, response)
                assert response["headers"]["x-content-type-options"] == "nosniff", (key, response)
                async_responses[key] = response

            image_trigger = open_preview("image")
            expect(page.locator("#preview-image")).to_be_visible()
            expect(page.locator("#preview-status")).to_be_hidden()
            page.screenshot(path=str(output / "attachment-preview-image.png"))
            page.locator("#preview-next").click()
            expect(page.locator("#lightbox-title")).to_have_text("report.pdf")
            page.locator("#preview-prev").click()
            expect(page.locator("#lightbox-title")).to_have_text("screenshot.png")
            page.locator("#preview-close").click()
            expect(image_trigger).to_be_focused()

            open_preview("pdf")
            expect(page.locator("#preview-frame")).to_be_visible()
            page.locator("#preview-close").click()

            open_preview("html")
            frame = page.locator("#preview-frame")
            expect(frame).to_have_attribute("sandbox", "allow-scripts")
            assert "allow-same-origin" not in (frame.get_attribute("sandbox") or "")
            html_csp = async_responses["html"]["headers"]["content-security-policy"]
            assert "sandbox allow-scripts" in html_csp
            assert "allow-same-origin" not in html_csp
            page.wait_for_function("window.__previewMessages.some(m => m.dom === 'blocked' && m.cookie === 'blocked' && m.storage === 'blocked')")
            assert page.evaluate("document.body.dataset.htmlTouched") is None
            frame.focus()
            page.keyboard.press("Escape")
            expect(page.locator("#lightbox")).to_have_count(0)

            open_preview("svg")
            expect(page.locator("#preview-image")).to_be_visible()
            svg_csp = async_responses["svg"]["headers"]["content-security-policy"]
            assert "sandbox" in svg_csp
            assert "image/svg+xml" in async_responses["svg"]["headers"]["content-type"]
            assert page.evaluate("document.body.dataset.svgTouched") is None
            page.locator("#preview-close").click()

            for key in ("md", "json", "log"):
                trigger = open_preview(key)
                text_block = page.locator("#preview-text")
                expect(text_block).to_contain_text("<script>alert(1)</script>")
                assert "<script>" not in text_block.inner_html()
                assert page.locator("#preview-status").is_hidden()
                if key == "log":
                    page.keyboard.press("Escape")
                else:
                    page.locator("#preview-close").click()
                expect(page.locator("#lightbox")).to_have_count(0)
                expect(trigger).to_be_focused()

            open_preview("audio")
            expect(page.locator("#preview-media")).to_have_attribute("controls", "")
            expect(page.locator("#preview-status")).to_be_hidden(timeout=10000)
            assert page.locator("#preview-media").evaluate("el => el.readyState >= 1")
            page.locator("#preview-close").click()
            open_preview("video")
            expect(page.locator("#preview-media")).to_have_attribute("controls", "")
            expect(page.locator("#preview-status")).to_be_hidden(timeout=10000)
            assert page.locator("#preview-media").evaluate("el => el.readyState >= 1")
            page.locator("#preview-close").click()

            with page.expect_download() as download_info:
                page.locator(f".attachment-link[href$=\"{attachments['zip']['id']}\"]").click()
            assert download_info.value.suggested_filename == "archive.zip"

            request = page.request.get(
                f"{url}/api/ui/tasks/{tid}/attachments/{attachments['video']['id']}?preview=1",
                headers={"Authorization": "Bearer pagination-fixture", "Range": "bytes=1-3"},
            )
            assert request.status == 206 and request.headers["content-range"].startswith("bytes 1-3/")
            assert errors == [], errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, default=Path("/tmp/agent-todo-attachment-preview"))
    main(parser.parse_args().output_dir)
    print("attachment preview browser checks passed")
