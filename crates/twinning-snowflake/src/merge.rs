//! Single bound source row, equality keys, one integer GREATEST update
//! and optional CURRENT_TIMESTAMP. Reject other shapes before any writes.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use sqlparser::{
    dialect::SnowflakeDialect,
    keywords::Keyword::*,
    parser::{Parser, ParserError},
    tokenizer::Token,
};

use crate::catalog::{SnowflakeCatalog, SnowflakeTable, SnowflakeType, normalize_identifier};

struct Plan {
    source: Vec<usize>,
    keys: Vec<usize>,
    maximum: usize,
    timestamp: Option<usize>,
}

fn invalid() -> ParserError {
    ParserError::ParserError("unsupported MERGE".into())
}

fn ident(p: &mut Parser<'_>) -> Result<String, ParserError> {
    Ok(normalize_identifier(&p.parse_identifier(false)?))
}

fn column(p: &mut Parser<'_>, table: &SnowflakeTable) -> Result<usize, ParserError> {
    let name = ident(p)?;
    table
        .columns
        .iter()
        .position(|c| c.name == name)
        .ok_or_else(invalid)
}

fn qualified(
    p: &mut Parser<'_>,
    table: &SnowflakeTable,
    alias: &str,
) -> Result<usize, ParserError> {
    if ident(p)? != alias {
        return Err(invalid());
    }
    p.expect_token(&Token::Period)?;
    column(p, table)
}

fn now(p: &mut Parser<'_>) -> Result<(), ParserError> {
    p.expect_keyword(CURRENT_TIMESTAMP)?;
    p.expect_token(&Token::LParen)?;
    p.expect_token(&Token::RParen)?;
    Ok(())
}

fn parse(p: &mut Parser<'_>, table: &SnowflakeTable) -> Result<Plan, ParserError> {
    p.expect_keyword(AS)?;
    let target = ident(p)?;
    p.expect_keyword(USING)?;
    p.expect_token(&Token::LParen)?;
    p.expect_keyword(SELECT)?;
    let mut source = Vec::new();
    loop {
        p.expect_token(&Token::Placeholder("?".into()))?;
        p.expect_keyword(AS)?;
        let id = column(p, table)?;
        if source.contains(&id) {
            return Err(invalid());
        }
        source.push(id);
        if !p.consume_token(&Token::Comma) {
            break;
        }
    }
    p.expect_token(&Token::RParen)?;
    p.expect_keyword(AS)?;
    let alias = ident(p)?;
    if alias == target {
        return Err(invalid());
    }
    p.expect_keyword(ON)?;
    let mut keys = Vec::new();
    loop {
        let id = qualified(p, table, &target)?;
        p.expect_token(&Token::Eq)?;
        if qualified(p, table, &alias)? != id || !source.contains(&id) || keys.contains(&id) {
            return Err(invalid());
        }
        keys.push(id);
        if !p.parse_keyword(AND) {
            break;
        }
    }
    p.expect_keywords(&[WHEN, MATCHED, THEN, UPDATE, SET])?;
    let maximum = column(p, table)?;
    p.expect_token(&Token::Eq)?;
    if keys.contains(&maximum) || !source.contains(&maximum) || ident(p)? != "GREATEST" {
        return Err(invalid());
    }
    p.expect_token(&Token::LParen)?;
    if qualified(p, table, &target)? != maximum {
        return Err(invalid());
    }
    p.expect_token(&Token::Comma)?;
    if qualified(p, table, &alias)? != maximum {
        return Err(invalid());
    }
    p.expect_token(&Token::RParen)?;
    let timestamp = if p.consume_token(&Token::Comma) {
        let id = column(p, table)?;
        if source.contains(&id)
            || !matches!(table.columns[id].sf_type, SnowflakeType::TimestampTz { .. })
        {
            return Err(invalid());
        }
        p.expect_token(&Token::Eq)?;
        now(p)?;
        Some(id)
    } else {
        None
    };

    p.expect_keywords(&[WHEN, NOT, MATCHED, THEN, INSERT])?;
    p.expect_token(&Token::LParen)?;
    let mut insert = Vec::new();
    loop {
        let id = column(p, table)?;
        if insert.contains(&id) || !(source.contains(&id) || timestamp == Some(id)) {
            return Err(invalid());
        }
        insert.push(id);
        if !p.consume_token(&Token::Comma) {
            break;
        }
    }
    if insert.len() != table.columns.len() {
        return Err(invalid());
    }
    p.expect_token(&Token::RParen)?;
    p.expect_keyword(VALUES)?;
    p.expect_token(&Token::LParen)?;
    for (position, id) in insert.into_iter().enumerate() {
        if position != 0 {
            p.expect_token(&Token::Comma)?;
        }
        if timestamp == Some(id) {
            now(p)?;
        } else if qualified(p, table, &alias)? != id {
            return Err(invalid());
        }
    }
    p.expect_token(&Token::RParen)?;
    let _ = p.consume_token(&Token::SemiColon);
    p.expect_token(&Token::EOF)?;
    Ok(Plan {
        source,
        keys,
        maximum,
        timestamp,
    })
}

pub(crate) fn execute(
    sql: &str,
    catalog: &mut SnowflakeCatalog,
    bindings: &[Value],
) -> Result<(i64, i64), &'static str> {
    let mut parser = Parser::new(&SnowflakeDialect {})
        .try_with_sql(sql)
        .map_err(|_| "Invalid MERGE")?;
    parser
        .expect_keywords(&[MERGE, INTO])
        .map_err(|_| "Expected MERGE INTO")?;
    let name = ident(&mut parser).map_err(|_| "Expected MERGE table")?;
    let table = catalog
        .tables
        .iter_mut()
        .find(|t| t.name == name)
        .ok_or("Unknown MERGE table")?;
    let plan = parse(&mut parser, table).map_err(|_| "Unsupported single-row MERGE")?;
    if bindings.len() != plan.source.len() {
        return Err("MERGE binding count mismatch");
    }
    let mut row = vec![Value::Null; table.columns.len()];
    for (&id, value) in plan.source.iter().zip(bindings) {
        match &table.columns[id].sf_type {
            SnowflakeType::Text { char_length, .. }
                if value
                    .as_str()
                    .is_some_and(|s| s.chars().count() as i64 <= *char_length) => {}
            SnowflakeType::Fixed {
                precision,
                scale: 0,
            } if value
                .as_i64()
                .is_some_and(|n| n.unsigned_abs().to_string().len() as i64 <= *precision) => {}
            _ => return Err("Invalid MERGE binding type or size"),
        }
        row[id] = value.clone();
    }
    if let Some(id) = plan.timestamp {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "Clock before epoch")?;
        row[id] = json!(elapsed.as_micros() as i64);
    }
    let high = plan.maximum;
    let incoming = row[high].as_i64().ok_or("Expected integer GREATEST")?;
    // Validate every match before changing any row. SQL does not imply
    // uniqueness: report the actual number updated, even for duplicates.
    let mut updates = Vec::new();
    for existing in &mut table.rows {
        if existing.len() != row.len() {
            return Err("Unexpected stored row width");
        }
        if plan.keys.iter().all(|&i| existing[i] == row[i]) {
            let current = existing[high].as_i64().ok_or("Expected stored integer")?;
            updates.push((existing, current.max(incoming)));
        }
    }
    if updates.is_empty() {
        table.rows.push(row);
        return Ok((1, 0));
    }
    let count = updates.len() as i64;
    for (existing, value) in updates {
        existing[high] = json!(value);
        if let Some(id) = plan.timestamp {
            existing[id] = row[id].clone();
        }
    }
    Ok((0, count))
}
