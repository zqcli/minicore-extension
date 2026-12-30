//! Pinned `Chat · All Messages` right-pane transcript renderer embedded inside
//! the unified `Threads` workspace: 100% native `minicore-tui` conversation
//! transcript with continuous `#U<n>` numbering via `rails::render_user_card`,
//! clickable `╭ #U<n>` reply-quote jumps + `[← Back to Thread]` / `[← Back]`
//! return strip, full Markdown + `boxmaid` Mermaid previews, and on-demand `/`
//! history search (`chrome::draw_filter_header_buf`).

use minicore_ui_kit::chrome;
use minicore_ui_kit::rails::{self, UserCardOptions};
use minicore_ui_kit::scrollbar;
use minicore_ui_kit::split;
use minicore_ui_kit::wrap;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};

use crate::store::ChatMessage;
use crate::ui::app::{FlowFocus, UiApp};
use crate::ui::layout::{
    DetailActionKind, HitTarget, MermaidSource, RenderedDoc, ReplyTarget, ThemeBundle,
    append_callout, append_markdown_to_doc, count_user_card_rows, find_substring_col_range,
    format_router_kind_label, format_time_hhmm, set_spans_clipped, set_text_clipped,
    single_line_preview, split_scoped_message,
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
        app.chat.search_dropdown_area = Rect::default();
        return;
    }
    app.chat.search_dropdown_area = Rect::default();
    let theme = app.theme;
    let detail_focused = app.flow_focus == FlowFocus::Results;

    // Optional on-demand search header (opened via `/` or `Ctrl+F` or clicking `[/ search]`),
    // OR lightweight `[← Back to Thread]` / `[← Back]` return strip, OR clean pane title bar.
    let mut stream_y;
    if app.chat.search_open {
        let search_focused = detail_focused;
        let close_btn = "[×]";
        let close_w = wrap::width(close_btn) as u16;
        let count_str = if !app.chat.search_hits.is_empty() {
            let sel = app
                .chat
                .search_selected
                .min(app.chat.search_hits.len().saturating_sub(1))
                + 1;
            format!("{sel}/{}", app.chat.search_hits.len())
        } else {
            String::new()
        };
        let count_w = wrap::width(&count_str) as u16;
        let right_reserve = if area.width > close_w + count_w + 12 {
            close_w + if count_w > 0 { count_w + 2 } else { 0 } + 1
        } else if area.width > close_w + 8 {
            close_w + 1
        } else {
            0
        };
        let input_w = area.width.saturating_sub(right_reserve);
        let line = chrome::filter_line(
            &app.chat.search_query,
            "search history…",
            search_focused,
            usize::from(input_w),
            theme.styles,
        );
        let after_hdr =
            chrome::draw_filter_header_buf(buf, area, line, search_focused, theme.styles);
        app.hits.push(
            Rect::new(area.x, area.y, input_w.max(1), 1),
            HitTarget::ChatSearchInput,
        );
        if right_reserve > 0 {
            let cx = area.right().saturating_sub(close_w);
            buf.set_string(cx, area.y, close_btn, theme.styles.dim());
            app.hits.push(
                Rect::new(cx, area.y, close_w, 1),
                HitTarget::ChatSearchToggle,
            );
            if count_w > 0 && area.width > close_w + count_w + 12 {
                let cnt_x = cx.saturating_sub(count_w + 2);
                buf.set_string(cnt_x, area.y, &count_str, theme.styles.meta());
            }
        }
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

    if let Some(drift) = app.snapshot.router_status.router_config_drift.as_ref()
        && stream_y + 1 < area.bottom()
    {
        let alert = drift.format_alert();
        let warn_style = theme.surface.warning_on_surface_style();
        buf.set_style(Rect::new(area.x, stream_y, area.width, 1), warn_style);
        set_text_clipped(buf, area.x, stream_y, area.width, &alert, warn_style);
        stream_y = stream_y.saturating_add(1);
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
    if app.flow_focus == FlowFocus::Results {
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
    app.chat.search_dropdown_area = area;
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

    let total = app.chat.search_hits.len();
    if total == 0 {
        return;
    }
    let max_rows = usize::from(area.height).max(1);
    let sel = app.chat.search_selected.min(total.saturating_sub(1));
    let (first, slots) = split::list_window(
        (!app.chat.search_free_scroll).then_some(sel),
        total,
        max_rows,
        1,
        app.chat.search_scroll,
    );
    app.chat.search_scroll = first;
    let thumb = scrollbar::thumb(max_rows, total, first);
    let content_w = if thumb.is_some() {
        area.width.saturating_sub(2)
    } else {
        area.width
    };

    for (slot, idx) in (first..total).take(slots).enumerate() {
        let hit = &app.chat.search_hits[idx];
        let y = area.y + slot as u16;
        let selected = idx == sel;
        let row_rect = Rect::new(area.x, y, content_w, 1);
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
            single_line_preview(display_excerpt, usize::from(content_w.saturating_sub(14)));
        set_spans_clipped(
            buf,
            area.x.saturating_add(2),
            y,
            content_w.saturating_sub(2),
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

    if let Some(thumb) = thumb {
        scrollbar::draw_scrollbar(
            buf,
            area.right().saturating_sub(1),
            area.y,
            max_rows,
            thumb,
            theme.styles,
        );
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

    for msg in &app.snapshot.chat_messages {
        doc.push_blank();
        let msg_start_row = doc.lines.len();
        row_map.push((msg.id.clone(), msg_start_row));
        let highlighted = app.chat.highlighted_message_id.as_deref() == Some(msg.id.as_str());

        if msg.direction == "user" {
            append_chat_reply_quote(&mut doc, msg, w, theme);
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
            let card_w = w.max(rails::MIN_WIDTH);
            let is_long_user = count_user_card_rows(display_body, card_w) > 12;
            let msg_key = format!("chat:{}", msg.id);
            let user_expanded = is_long_user && app.expanded_user_messages.contains(&msg_key);
            let collapse_suffix = if user_expanded {
                " · ▴ collapse"
            } else {
                ""
            };
            let reply_btn = if app.readonly_board {
                None
            } else if card_w >= 44 {
                Some("[↩ Reply]")
            } else if card_w >= 26 {
                Some("[↩]")
            } else {
                None
            };
            let reply_suffix = reply_btn.map(|b| format!(" · {b}")).unwrap_or_default();
            let meta = format!(
                "{num} · {}{state_suffix}{collapse_suffix}{reply_suffix}",
                format_time_hhmm(msg.created_at, tz)
            );
            let card_start = doc.lines.len();
            let opts = UserCardOptions {
                styles: theme.styles,
                width: card_w,
                meta_text: Some(meta.as_str()),
                prefix_rows: &prefix_rows,
                max_collapsed_rows: Some(12),
                expanded: user_expanded,
                rail_override: highlighted
                    .then(|| theme.styles.accent().add_modifier(Modifier::BOLD)),
            };
            for line in rails::render_user_card(display_body, &opts, |_, _, _| {}) {
                doc.push_line(line);
            }
            if is_long_user {
                let toggle_row = if !user_expanded {
                    (card_start..doc.lines.len())
                        .find(|&r| doc.lines[r].to_string().contains("more lines"))
                        .unwrap_or_else(|| doc.lines.len().saturating_sub(2))
                } else {
                    doc.lines.len().saturating_sub(2)
                };
                doc.push_inline_action(
                    toggle_row,
                    0,
                    card_w,
                    DetailActionKind::ToggleUserMessage(msg_key),
                );
            }
            if let Some(btn) = reply_btn {
                for row in (card_start..doc.lines.len()).rev() {
                    if let Some((c0, c1)) = find_substring_col_range(&doc.lines[row], btn) {
                        doc.push_inline_action(
                            row,
                            c0,
                            c1,
                            DetailActionKind::StartReply {
                                message_id: msg.id.clone(),
                                thread_id: msg.thread_id.clone(),
                                label: num.clone(),
                                preview: single_line_preview(display_body, 80),
                            },
                        );
                        break;
                    }
                }
            }
            if !app.readonly_board {
                doc.push_reply_message_span(
                    msg_start_row,
                    doc.lines.len(),
                    ReplyTarget {
                        message_id: msg.id.clone(),
                        thread_id: msg.thread_id.clone(),
                        label: num.clone(),
                        preview: single_line_preview(display_body, 80),
                    },
                );
            }
        } else {
            // Reply message: optional clickable `╭ ↩ <label> · ...` reply quote line.
            append_chat_reply_quote(&mut doc, msg, w, theme);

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
            let sender = if msg.kind == "ack" {
                "Router · Ack"
            } else if matches!(msg.kind.as_str(), "question" | "decision") {
                "Router · Decision"
            } else if msg
                .report_id
                .as_deref()
                .is_some_and(|r| r.starts_with("helper-"))
            {
                "router · helper (mem)"
            } else if msg.report_id.is_some() {
                "router · worker report"
            } else if msg.kind == "final" {
                "Router · Final"
            } else {
                "router"
            };
            let meta_row = doc.lines.len();
            let meta_text = format!("{sender} · {}", format_time_hhmm(msg.created_at, tz));
            let meta_w = 2 + wrap::width(&meta_text);
            let avail_for_btn = w.saturating_sub(meta_w);
            let reply_btn = if app.readonly_board {
                None
            } else if avail_for_btn >= 11 {
                Some("[↩ Reply]")
            } else if avail_for_btn >= 5 {
                Some("[↩]")
            } else {
                None
            };
            let mut meta_spans = vec![
                Span::raw("  "),
                Span::styled(
                    meta_text,
                    if highlighted {
                        theme.styles.accent()
                    } else {
                        theme.styles.meta()
                    },
                ),
            ];
            let mut btn_cols: Option<(usize, usize)> = None;
            if let Some(btn) = reply_btn {
                let c0 = meta_w + 2;
                let c1 = c0 + wrap::width(btn);
                meta_spans.push(Span::raw("  "));
                meta_spans.push(Span::styled(btn, theme.styles.accent()));
                btn_cols = Some((c0, c1));
            }
            doc.push_chrome(Line::from(rails::clip(meta_spans, w)));
            if let Some((c0, c1)) = btn_cols {
                let reply_label = format_router_kind_label(Some(msg.kind.as_str()));
                doc.push_inline_action(
                    meta_row,
                    c0,
                    c1,
                    DetailActionKind::StartReply {
                        message_id: msg.id.clone(),
                        thread_id: msg.thread_id.clone(),
                        label: reply_label,
                        preview: single_line_preview(&msg.text, 80),
                    },
                );
            }
            if !app.readonly_board {
                doc.push_reply_message_span(
                    msg_start_row,
                    doc.lines.len(),
                    ReplyTarget {
                        message_id: msg.id.clone(),
                        thread_id: msg.thread_id.clone(),
                        label: format_router_kind_label(Some(msg.kind.as_str())),
                        preview: single_line_preview(&msg.text, 80),
                    },
                );
            }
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

    doc.set_mermaid_source(MermaidSource::Chat);
    (doc, row_map)
}

fn append_chat_reply_quote(
    doc: &mut RenderedDoc,
    msg: &ChatMessage,
    width: usize,
    theme: &ThemeBundle,
) {
    let Some(reply_to_id) = msg.reply_to.as_deref().filter(|s| !s.trim().is_empty()) else {
        return;
    };
    if msg.parent_user_seq.is_none()
        && msg.parent_seq.is_none()
        && msg.parent_preview.is_none()
        && msg.parent_direction.is_none()
        && msg.parent_kind.is_none()
    {
        return;
    }
    let quote_row = doc.lines.len();
    let parent_label = if msg.parent_direction.as_deref() == Some("user")
        || (msg.parent_direction.is_none() && msg.parent_user_seq.is_some())
    {
        msg.parent_user_seq
            .map(|n| format!("#U{n}"))
            .or_else(|| msg.parent_seq.map(|s| format!("#{s}")))
            .unwrap_or_else(|| "User".to_owned())
    } else if msg.parent_direction.as_deref() == Some("reply") || msg.parent_kind.is_some() {
        format_router_kind_label(msg.parent_kind.as_deref())
    } else {
        msg.parent_seq
            .map(|s| format!("#{s}"))
            .unwrap_or_else(|| "parent".to_owned())
    };
    let prefix = format!("  ╭ ↩ {parent_label}");
    let prefix_w = wrap::width(&prefix);
    let preview = msg
        .parent_preview
        .as_deref()
        .map(|raw| {
            let (_, body) = split_scoped_message(raw);
            let clean = if body.trim().is_empty() { raw } else { body };
            let budget = width.saturating_sub(prefix_w + 4).max(8);
            format!(" · {}", single_line_preview(clean, budget))
        })
        .unwrap_or_default();
    let full_w = (prefix_w + wrap::width(&preview)).min(width);
    doc.push_line(Line::from(rails::clip(
        vec![
            Span::styled(prefix, theme.styles.accent()),
            Span::styled(preview, theme.styles.dim()),
        ],
        width,
    )));
    doc.push_inline_action(
        quote_row,
        2,
        full_w,
        DetailActionKind::ChatReplyQuote {
            target_id: reply_to_id.to_owned(),
        },
    );
}
