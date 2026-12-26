//! Pinned `Chat · All Messages` right-pane transcript renderer embedded inside
//! the unified `Threads` workspace: 100% native `minicore-tui` conversation
//! transcript with continuous `#U<n>` numbering via `rails::render_user_card`,
//! clickable `╭ #U<n>` reply-quote jumps + `[← Back to Thread]` / `[← Back]`
//! return strip, full Markdown + `boxmaid` Mermaid previews, and on-demand `/`
//! history search (`chrome::draw_filter_header_buf`).

use minicore_ui_kit::chrome;
use minicore_ui_kit::rails::{self, UserCardOptions};
use minicore_ui_kit::wrap;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};

use crate::ui::app::{FlowFocus, UiApp};
use crate::ui::layout::{
    DetailActionKind, HitTarget, RenderedDoc, ThemeBundle, append_callout, append_markdown_to_doc,
    format_time_hhmm, set_spans_clipped, set_text_clipped, single_line_preview,
    split_scoped_message,
};

/// Renders the full `Chat · All Messages` pane inside the `Threads` right column
/// (or full body in narrow `<80` master-detail mode). The bottom docked Composer
/// is rendered uniformly by `flow::draw_docked_composer`.
pub fn draw_chat_pane(
    buf: &mut Buffer,
    area: Rect,
    scrollbar_x: u16,
    narrow_mode: bool,
    app: &mut UiApp,
) {
    if area.is_empty() || area.height < 2 {
        return;
    }
    let theme = app.theme;
    let detail_focused = app.flow_focus == FlowFocus::Detail;

    // Optional on-demand search header (opened via `/` or `Ctrl+F` or clicking `[/ search]`),
    // OR lightweight `[← Back to Thread]` / `[← Back]` return strip, OR clean pane title bar.
    let mut stream_y;
    if app.chat.search_open {
        let search_focused = detail_focused;
        let line = chrome::filter_line(
            &app.chat.search_query,
            "search history…",
            search_focused,
            usize::from(area.width),
            theme.styles,
        );
        app.hits.push(
            Rect::new(area.x, area.y, area.width, 1),
            HitTarget::ChatSearchToggle,
        );
        let after_hdr =
            chrome::draw_filter_header_buf(buf, area, line, search_focused, theme.styles);
        stream_y = after_hdr.y;

        if app.chat.search_error.is_some() || !app.chat.search_hits.is_empty() {
            let max_drop = area.bottom().saturating_sub(stream_y).saturating_sub(2);
            let want_h = if app.chat.search_error.is_some() {
                1u16
            } else {
                app.chat.search_hits.len().min(5) as u16
            };
            let drop_h = want_h.min(max_drop);
            if drop_h > 0 {
                let drop_rect = Rect::new(area.x, stream_y, area.width, drop_h);
                draw_search_results(buf, drop_rect, app);
                stream_y = drop_rect.bottom();
                if stream_y + 1 < area.bottom() {
                    chrome::draw_rule(buf, area.x, stream_y, area.width, false, theme.styles);
                    stream_y = stream_y.saturating_add(1);
                }
            }
        }
    } else if !app.chat.return_stack.is_empty() || app.has_thread_return_target() {
        draw_return_strip(
            buf,
            Rect::new(area.x, area.y, area.width, 1),
            narrow_mode,
            app,
        );
        stream_y = area.y.saturating_add(1);
        if stream_y + 1 < area.bottom() {
            chrome::draw_rule(
                buf,
                area.x,
                stream_y,
                area.width,
                detail_focused,
                theme.styles,
            );
            stream_y = stream_y.saturating_add(1);
        }
    } else {
        draw_chat_header(
            buf,
            Rect::new(area.x, area.y, area.width, 1),
            narrow_mode,
            app,
        );
        stream_y = area.y.saturating_add(1);
        if stream_y + 1 < area.bottom() {
            chrome::draw_rule(
                buf,
                area.x,
                stream_y,
                area.width,
                detail_focused,
                theme.styles,
            );
            stream_y = stream_y.saturating_add(1);
        }
    }

    let stream_h = area.bottom().saturating_sub(stream_y);
    if stream_h == 0 {
        return;
    }
    let stream_rect = Rect::new(area.x, stream_y, area.width, stream_h);

    // Build full-width transcript document.
    let doc_w = usize::from(stream_rect.width);
    let (doc, row_map) = build_chat_doc(app, doc_w, &theme);
    app.chat.message_rows = row_map;
    app.chat.viewport.set_doc(doc, true);

    // Honor any pending message jump ONLY once the target message is present in
    // this frame's `message_rows`; otherwise keep waiting for the anchored snapshot.
    let pending_hit = app.chat.pending_jump_id.as_deref().and_then(|target_id| {
        app.chat
            .message_rows
            .iter()
            .find(|(id, _)| id == target_id)
            .map(|(_, row)| (target_id.to_owned(), *row))
    });
    if let Some((target_id, row)) = pending_hit {
        app.chat.viewport.area = stream_rect;
        app.chat.viewport.jump_to_row(row);
        app.chat.highlighted_message_id = Some(target_id);
        app.chat.pending_jump_id = None;
    }

    app.chat.viewport.render(
        buf,
        stream_rect,
        scrollbar_x,
        true,
        &theme,
        &mut app.hits,
        HitTarget::ChatViewport,
    );
}

fn draw_chat_header(buf: &mut Buffer, area: Rect, narrow_mode: bool, app: &mut UiApp) {
    let theme = app.theme;
    let mut right_used: u16 = 0;

    let search_btn = "[/ search]";
    let sw = wrap::width(search_btn) as u16;
    if area.width > sw + 16 {
        let sx = area.right().saturating_sub(sw);
        buf.set_string(sx, area.y, search_btn, theme.styles.accent());
        app.hits
            .push(Rect::new(sx, area.y, sw, 1), HitTarget::ChatSearchToggle);
        right_used = sw + 2;
    }

    if narrow_mode {
        let back = "[← List]";
        let bw = wrap::width(back) as u16;
        if area.width > right_used + bw + 10 {
            let bx = area.right().saturating_sub(right_used + bw);
            buf.set_string(bx, area.y, back, theme.styles.accent());
            app.hits
                .push(Rect::new(bx, area.y, bw, 1), HitTarget::FlowBackToList);
            right_used += bw + 2;
        }
    }

    let mut spans = vec![
        Span::styled(
            if app.router_is_routing() {
                format!("{} ", app.spinner_glyph())
            } else {
                "◎ ".to_owned()
            },
            theme.styles.accent(),
        ),
        Span::styled("Chat · All Messages", theme.styles.bold()),
    ];
    if app.flow_focus == FlowFocus::Detail {
        spans.push(Span::styled(" · scrolling", theme.styles.accent()));
    } else if app.flow_focus == FlowFocus::Composer {
        spans.push(Span::styled(" · messaging", theme.styles.accent()));
    }
    set_spans_clipped(
        buf,
        area.x,
        area.y,
        area.width.saturating_sub(right_used),
        spans,
    );
}

fn draw_return_strip(buf: &mut Buffer, area: Rect, narrow_mode: bool, app: &mut UiApp) {
    let theme = app.theme;
    let to_threads = app.chat.return_stack.is_empty() && app.has_thread_return_target();
    let back = if to_threads {
        "[← Back to Thread]"
    } else {
        "[← Back]"
    };
    let bw = (wrap::width(back) as u16).min(area.width);
    if bw > 0 {
        buf.set_string(
            area.x,
            area.y,
            back,
            theme.styles.accent().add_modifier(Modifier::BOLD),
        );
        app.hits
            .push(Rect::new(area.x, area.y, bw, 1), HitTarget::ChatReturnBack);
    }

    let mut right_used: u16 = 0;
    let search_btn = "[/ search]";
    let sw = wrap::width(search_btn) as u16;
    if area.width > bw + sw + 6 {
        let sx = area.right().saturating_sub(sw);
        buf.set_string(sx, area.y, search_btn, theme.styles.accent());
        app.hits
            .push(Rect::new(sx, area.y, sw, 1), HitTarget::ChatSearchToggle);
        right_used = sw + 2;
    }
    if narrow_mode {
        let list_btn = "[← List]";
        let lw = wrap::width(list_btn) as u16;
        if area.width > bw + right_used + lw + 6 {
            let lx = area.right().saturating_sub(right_used + lw);
            buf.set_string(lx, area.y, list_btn, theme.styles.accent());
            app.hits
                .push(Rect::new(lx, area.y, lw, 1), HitTarget::FlowBackToList);
            right_used += lw + 2;
        }
    }

    let hint_x = area.x.saturating_add(bw + 2);
    let hint_right = area.right().saturating_sub(right_used);
    if hint_x < hint_right {
        let hint = if to_threads {
            "Esc or Backspace to return to Thread"
        } else {
            "Esc or Backspace to return"
        };
        set_text_clipped(
            buf,
            hint_x,
            area.y,
            hint_right.saturating_sub(hint_x),
            hint,
            theme.styles.meta(),
        );
    }
}

fn draw_search_results(buf: &mut Buffer, area: Rect, app: &mut UiApp) {
    let theme = app.theme;
    if let Some(err) = app.chat.search_error.as_deref() {
        set_text_clipped(
            buf,
            area.x,
            area.y,
            area.width,
            &format!("Search failed: {err}"),
            theme.styles.failure(),
        );
        return;
    }

    let max_rows = usize::from(area.height);
    for (idx, hit) in app.chat.search_hits.iter().enumerate().take(max_rows) {
        let y = area.y + idx as u16;
        let selected = idx == app.chat.search_selected;
        let row_rect = Rect::new(area.x, y, area.width, 1);
        app.hits.push(row_rect, HitTarget::ChatSearchHit(idx));

        if selected {
            buf.set_string(
                row_rect.x,
                y,
                rails::RAIL,
                theme.styles.accent().add_modifier(Modifier::BOLD),
            );
        }

        let tag = hit
            .matched_user_seq
            .or(hit.parent_user_seq)
            .map(|n| format!("#U{n}"))
            .unwrap_or_else(|| format!("#{}", hit.matched_seq));
        let excerpt = if !hit.assistant_excerpt.is_empty() && hit.matched_direction == "reply" {
            &hit.assistant_excerpt
        } else {
            &hit.user_excerpt
        };
        let (_, clean_excerpt) = split_scoped_message(excerpt);
        let display_excerpt = if clean_excerpt.trim().is_empty() {
            excerpt.as_str()
        } else {
            clean_excerpt
        };
        let preview =
            single_line_preview(display_excerpt, usize::from(area.width.saturating_sub(14)));
        set_spans_clipped(
            buf,
            area.x.saturating_add(2),
            y,
            area.width.saturating_sub(2),
            vec![
                Span::styled(
                    format!("{tag} "),
                    theme.styles.accent().add_modifier(Modifier::BOLD),
                ),
                Span::styled(
                    preview,
                    if selected {
                        theme.styles.bold()
                    } else {
                        theme.styles.text()
                    },
                ),
            ],
        );

        if selected {
            buf.set_style(row_rect, theme.styles.selection());
        }
    }
}

fn build_chat_doc(
    app: &UiApp,
    width: usize,
    theme: &ThemeBundle,
) -> (RenderedDoc, Vec<(String, usize)>) {
    let mut doc = RenderedDoc::default();
    let mut row_map: Vec<(String, usize)> = Vec::new();
    let w = width.max(12);
    let tz = app.display_time_zone();

    let router_unconfirmed: Vec<_> = app
        .local_unconfirmed
        .iter()
        .filter(|u| u.target_kind == "router")
        .collect();

    if app.snapshot.chat_messages.is_empty() && router_unconfirmed.is_empty() {
        let msg = if !app.snapshot.loaded {
            "Loading conversation…"
        } else if !app.snapshot.ledger_ok {
            "Ledger unavailable"
        } else {
            "No messages yet. Type a message below to talk with SuperAgent Router."
        };
        doc.push_line(Line::from(Span::styled(msg, theme.styles.dim())));
        return (doc, row_map);
    }

    if app.snapshot.chat_has_more {
        doc.push_chrome(Line::from(Span::styled(
            "  ── Earlier history available (press / to search) ──",
            theme.styles.faint(),
        )));
        doc.push_blank();
    }

    let current_scroll = app.chat.viewport.scroll_top;

    for msg in &app.snapshot.chat_messages {
        doc.push_blank();
        let msg_start_row = doc.lines.len();
        row_map.push((msg.id.clone(), msg_start_row));
        let highlighted = app.chat.highlighted_message_id.as_deref() == Some(msg.id.as_str());

        if msg.direction == "user" {
            let (scoped, body) = split_scoped_message(&msg.text);
            let display_body = if body.trim().is_empty() {
                msg.text.as_str()
            } else {
                body
            };
            let mut prefix_rows: Vec<Vec<Span<'static>>> = Vec::new();
            if let Some((scope, task_short)) = scoped {
                let scope_label = match task_short {
                    Some(short) => format!("↪ {scope} · #{short}"),
                    None => format!("↪ {scope}"),
                };
                prefix_rows.push(vec![Span::styled(
                    scope_label,
                    theme.surface.tag_project_style(),
                )]);
            }

            let num = msg
                .user_seq
                .map(|n| format!("#U{n}"))
                .unwrap_or_else(|| format!("#{}", msg.seq));
            let state_suffix = match msg.state.as_str() {
                "pending" => " · ◌ queued",
                "claimed" => " · ● routing",
                "unknown" => " · ! needs check",
                _ => "",
            };
            let meta = format!(
                "{num} · {}{state_suffix}",
                format_time_hhmm(msg.created_at, tz)
            );
            let card_w = w.max(rails::MIN_WIDTH);
            let opts = UserCardOptions {
                styles: theme.styles,
                width: card_w,
                meta_text: Some(meta.as_str()),
                prefix_rows: &prefix_rows,
                max_collapsed_rows: Some(12),
                expanded: false,
                rail_override: highlighted
                    .then(|| theme.styles.accent().add_modifier(Modifier::BOLD)),
            };
            for line in rails::render_user_card(display_body, &opts, |_, _, _| {}) {
                doc.push_line(line);
            }
        } else {
            // Reply message: optional clickable `╭ #U<n> “...”` reply quote line.
            if let Some(reply_to_id) = msg.reply_to.as_deref()
                && (msg.parent_user_seq.is_some() || msg.parent_preview.is_some())
            {
                let quote_row = doc.lines.len();
                let num = msg
                    .parent_user_seq
                    .map(|n| format!("#U{n}"))
                    .or_else(|| msg.parent_seq.map(|s| format!("#{s}")))
                    .unwrap_or_else(|| "parent".to_owned());
                let preview = msg
                    .parent_preview
                    .as_deref()
                    .map(|raw| {
                        let (_, body) = split_scoped_message(raw);
                        let clean = if body.trim().is_empty() { raw } else { body };
                        format!(
                            " “{}”",
                            single_line_preview(clean, w.saturating_sub(18).max(8))
                        )
                    })
                    .unwrap_or_default();
                let prefix = format!("  ╭ {num}");
                let full_w = (wrap::width(&prefix) + wrap::width(&preview)).min(w);
                doc.push_line(Line::from(vec![
                    Span::styled(prefix, theme.styles.accent()),
                    Span::styled(preview, theme.styles.dim()),
                ]));
                doc.push_inline_action(
                    quote_row,
                    2,
                    full_w,
                    DetailActionKind::ChatReplyQuote {
                        target_id: reply_to_id.to_owned(),
                        return_scroll: current_scroll,
                    },
                );
            }

            append_markdown_to_doc(
                &mut doc,
                &msg.text,
                w,
                rails::INSET,
                theme.styles.text(),
                theme,
            );

            // Strictly 1 blank row between reply body and closing metadata.
            doc.ensure_single_blank();

            // Quiet closing meta line after the reply body (no repetitive pre-body header).
            let sender = if msg
                .report_id
                .as_deref()
                .is_some_and(|r| r.starts_with("helper-"))
            {
                "router · helper (mem)"
            } else if msg.report_id.is_some() {
                "router · worker report"
            } else {
                "router"
            };
            doc.push_chrome(Line::from(vec![
                Span::raw("  "),
                Span::styled(
                    format!("{sender} · {}", format_time_hhmm(msg.created_at, tz)),
                    if highlighted {
                        theme.styles.accent()
                    } else {
                        theme.styles.meta()
                    },
                ),
            ]));
        }
    }

    // Local unconfirmed Router messages (never auto-resent!).
    for item in router_unconfirmed {
        doc.push_blank();
        append_callout(
            &mut doc,
            w,
            "! UNCONFIRMED MESSAGE (NOT AUTO-RESENT)",
            &format!("{}\n{}", item.error, item.text),
            theme.surface.callout_block_rail_style(),
            theme
                .surface
                .callout_block_rail_style()
                .add_modifier(Modifier::BOLD),
            theme.styles.text(),
        );
        let btn_row = doc.lines.len();
        let retry = "[Retry same ID]";
        let dismiss = "[Dismiss]";
        doc.push_line(Line::from(vec![
            Span::raw("  "),
            Span::styled(retry, theme.styles.accent().add_modifier(Modifier::BOLD)),
            Span::raw("   "),
            Span::styled(dismiss, theme.styles.dim()),
        ]));
        doc.push_inline_action(
            btn_row,
            2,
            2 + wrap::width(retry),
            DetailActionKind::RetryUnconfirmed(item.message_id.clone()),
        );
        let d_start = 2 + wrap::width(retry) + 3;
        doc.push_inline_action(
            btn_row,
            d_start,
            d_start + wrap::width(dismiss),
            DetailActionKind::DismissUnconfirmed(item.message_id.clone()),
        );
    }

    (doc, row_map)
}
