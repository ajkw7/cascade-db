use std::fmt;

use cascade_core::{CascadeError, ColumnType, OrderedF64, Result, Scalar};

use crate::expr::{BinaryOp, Expr, SqlAggFunc};
use crate::physical::JoinType;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Ident(String),
    Number(String),
    Str(String),
    Comma,
    Star,
    LParen,
    RParen,
    Eq,
    Neq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Plus,
    Minus,
    Slash,
    Semicolon,
}

fn tokenize(input: &str) -> Result<Vec<Token>> {
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0usize;

    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        match ch {
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '+' => {
                tokens.push(Token::Plus);
                i += 1;
            }
            '-' => {
                // Handle negative number literals cleanly when appropriate.
                let is_neg_num = chars
                    .get(i + 1)
                    .map(|c| c.is_ascii_digit())
                    .unwrap_or(false)
                    && matches!(
                        tokens.last(),
                        None | Some(
                            Token::Comma
                                | Token::LParen
                                | Token::Eq
                                | Token::Neq
                                | Token::Lt
                                | Token::LtEq
                                | Token::Gt
                                | Token::GtEq
                                | Token::Plus
                                | Token::Minus
                                | Token::Star
                                | Token::Slash
                        )
                    );
                if is_neg_num {
                    let start = i;
                    i += 1;
                    while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                        i += 1;
                    }
                    let num: String = chars[start..i].iter().collect();
                    tokens.push(Token::Number(num));
                } else {
                    tokens.push(Token::Minus);
                    i += 1;
                }
            }
            '/' => {
                tokens.push(Token::Slash);
                i += 1;
            }
            ';' => {
                tokens.push(Token::Semicolon);
                i += 1;
            }
            '=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            '!' => {
                if chars.get(i + 1) == Some(&'=') {
                    tokens.push(Token::Neq);
                    i += 2;
                } else {
                    return Err(CascadeError::SqlParse("expected '=' after '!'".to_string()));
                }
            }
            '<' => {
                if chars.get(i + 1) == Some(&'=') {
                    tokens.push(Token::LtEq);
                    i += 2;
                } else if chars.get(i + 1) == Some(&'>') {
                    tokens.push(Token::Neq);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if chars.get(i + 1) == Some(&'=') {
                    tokens.push(Token::GtEq);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(CascadeError::SqlParse(
                        "unterminated string literal".to_string(),
                    ));
                }
                tokens.push(Token::Str(s));
            }
            c if c.is_ascii_digit() => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                let num: String = chars[start..i].iter().collect();
                tokens.push(Token::Number(num));
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
                {
                    i += 1;
                }
                let ident: String = chars[start..i].iter().collect();
                tokens.push(Token::Ident(ident));
            }
            other => {
                return Err(CascadeError::SqlParse(format!(
                    "unexpected character '{other}' in SQL"
                )));
            }
        }
    }

    Ok(tokens)
}

/// Parsed top-level SQL statement.
#[derive(Clone, Debug)]
pub enum SqlStatement {
    Select(SelectQuery),
    Explain { analyze: bool, query: SelectQuery },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectItem {
    pub expr: Expr,
    pub alias: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRef {
    /// Name in the catalog. For a subquery, its alias, or nothing if it has none.
    pub name: String,
    pub alias: Option<String>,
    /// The query of a derived table, as in `FROM (SELECT ...) AS alias`.
    pub subquery: Option<Box<SelectQuery>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinClause {
    pub join_type: JoinType,
    pub table: TableRef,
    pub left_on: Expr,
    pub right_on: Expr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderByItem {
    pub expr: Expr,
    pub descending: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectQuery {
    pub distinct: bool,
    pub projection: Vec<SelectItem>,
    pub from: TableRef,
    /// The first join. See `joins` for all of them.
    pub join: Option<JoinClause>,
    /// The joins after the first one. Each joins a table to the result of those before it.
    pub more_joins: Vec<JoinClause>,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

impl SelectQuery {
    /// All joins, in order.
    pub fn joins(&self) -> impl Iterator<Item = &JoinClause> {
        self.join.iter().chain(&self.more_joins)
    }

    /// Replaces each expression by what `f` returns for it.
    pub(crate) fn try_map_exprs(
        mut self,
        f: &mut dyn FnMut(&Expr) -> Result<Expr>,
    ) -> Result<Self> {
        let joins = self.join.iter_mut().chain(&mut self.more_joins);
        let exprs = joins
            .flat_map(|j| [&mut j.left_on, &mut j.right_on])
            .chain(self.projection.iter_mut().map(|item| &mut item.expr))
            .chain(&mut self.filter)
            .chain(&mut self.group_by)
            .chain(&mut self.having)
            .chain(self.order_by.iter_mut().map(|item| &mut item.expr));
        for expr in exprs {
            *expr = f(expr)?;
        }
        Ok(self)
    }
}

/// Writes the query as SQL.
impl fmt::Display for SelectQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SELECT {}", if self.distinct { "DISTINCT " } else { "" })?;
        for (i, item) in self.projection.iter().enumerate() {
            write!(f, "{}{}", if i > 0 { ", " } else { "" }, item.expr)?;
            if let Some(alias) = &item.alias {
                write!(f, " AS {alias}")?;
            }
        }
        write!(f, " FROM {}", self.from)?;
        for join in self.joins() {
            let kind = match join.join_type {
                JoinType::Inner => "JOIN",
                JoinType::Left => "LEFT JOIN",
                JoinType::Right => "RIGHT JOIN",
                JoinType::Full => "FULL JOIN",
            };
            write!(
                f,
                " {kind} {} ON {} = {}",
                join.table, join.left_on, join.right_on
            )?;
        }
        if let Some(filter) = &self.filter {
            write!(f, " WHERE {filter}")?;
        }
        for (i, expr) in self.group_by.iter().enumerate() {
            write!(f, "{}{expr}", if i > 0 { ", " } else { " GROUP BY " })?;
        }
        if let Some(having) = &self.having {
            write!(f, " HAVING {having}")?;
        }
        for (i, item) in self.order_by.iter().enumerate() {
            write!(
                f,
                "{}{}",
                if i > 0 { ", " } else { " ORDER BY " },
                item.expr
            )?;
            if item.descending {
                write!(f, " DESC")?;
            }
        }
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }
        if let Some(offset) = self.offset {
            write!(f, " OFFSET {offset}")?;
        }
        Ok(())
    }
}

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.subquery {
            Some(query) => write!(f, "({query})")?,
            None => write!(f, "{}", self.name)?,
        }
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// Parses a single SQL `SELECT`, `EXPLAIN`, or `EXPLAIN ANALYZE` statement.
pub fn parse_sql(sql: &str) -> Result<SqlStatement> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser { tokens, pos: 0 };
    let stmt = parser.parse_statement()?;
    while parser.peek() == Some(&Token::Semicolon) {
        parser.advance();
    }
    if parser.peek().is_some() {
        return Err(CascadeError::SqlParse(format!(
            "unexpected trailing token: {:?}",
            parser.peek()
        )));
    }
    Ok(stmt)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn advance(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn match_keyword(&mut self, kw: &str) -> bool {
        if let Some(Token::Ident(s)) = self.peek()
            && s.eq_ignore_ascii_case(kw)
        {
            self.pos += 1;
            return true;
        }
        false
    }

    /// Matches `kw` only if an operand follows, because it may also be the name of a column.
    fn match_operator_keyword(&mut self, kw: &str) -> bool {
        let start = self.pos;
        if self.match_keyword(kw) {
            let operand = match self.peek() {
                Some(Token::Ident(s)) => !s.eq_ignore_ascii_case("AS") && !self.is_clause_keyword(),
                Some(Token::Star | Token::LParen | Token::Number(_) | Token::Str(_)) => true,
                // A sign, unless it subtracts from the column.
                Some(Token::Minus) => {
                    kw != "DISTINCT"
                        && matches!(self.tokens.get(self.pos + 1), Some(Token::Number(_)))
                }
                _ => false,
            };
            if operand {
                return true;
            }
        }
        self.pos = start;
        false
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<()> {
        if self.match_keyword(kw) {
            Ok(())
        } else {
            Err(CascadeError::SqlParse(format!(
                "expected keyword '{kw}', got {:?}",
                self.peek()
            )))
        }
    }

    fn expect_token(&mut self, expected: Token) -> Result<()> {
        match self.advance() {
            Some(tok) if tok == expected => Ok(()),
            other => Err(CascadeError::SqlParse(format!(
                "expected {expected:?}, got {other:?}"
            ))),
        }
    }

    fn parse_ident(&mut self) -> Result<String> {
        match self.advance() {
            Some(Token::Ident(s)) => Ok(s),
            other => Err(CascadeError::SqlParse(format!(
                "expected identifier, got {other:?}"
            ))),
        }
    }

    fn is_clause_keyword(&self) -> bool {
        matches!(
            self.peek(),
            Some(Token::Ident(s)) if matches!(
                s.to_ascii_uppercase().as_str(),
                "FROM" | "WHERE" | "GROUP" | "HAVING" | "ORDER" | "LIMIT" | "OFFSET" | "INNER" | "LEFT" | "RIGHT"
                    | "FULL" | "JOIN" | "ON"
            )
        )
    }

    fn parse_statement(&mut self) -> Result<SqlStatement> {
        if self.match_keyword("EXPLAIN") {
            let analyze = self.match_keyword("ANALYZE");
            let query = self.parse_select()?;
            Ok(SqlStatement::Explain { analyze, query })
        } else {
            Ok(SqlStatement::Select(self.parse_select()?))
        }
    }

    fn parse_select(&mut self) -> Result<SelectQuery> {
        self.expect_keyword("SELECT")?;
        let distinct = self.match_operator_keyword("DISTINCT");
        let mut projection = Vec::new();
        loop {
            let expr = self.parse_expr()?;
            let alias = if self.match_keyword("AS")
                || (matches!(self.peek(), Some(Token::Ident(_))) && !self.is_clause_keyword())
            {
                Some(self.parse_ident()?)
            } else {
                None
            };
            projection.push(SelectItem { expr, alias });
            if self.peek() == Some(&Token::Comma) {
                self.advance();
            } else {
                break;
            }
        }

        self.expect_keyword("FROM")?;
        let from = self.parse_table_ref()?;

        let mut joins = Vec::new();
        while let Some(join_type) = self.match_join()? {
            joins.push(self.parse_join(join_type)?);
        }
        let mut joins = joins.into_iter();

        let filter = if self.match_keyword("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.match_keyword("GROUP") {
            self.expect_keyword("BY")?;
            loop {
                group_by.push(self.parse_expr()?);
                if self.peek() == Some(&Token::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
        }

        let having = if self.match_keyword("HAVING") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut order_by = Vec::new();
        if self.match_keyword("ORDER") {
            self.expect_keyword("BY")?;
            loop {
                let expr = self.parse_expr()?;
                let descending = if self.match_keyword("DESC") {
                    true
                } else {
                    let _ = self.match_keyword("ASC");
                    false
                };
                order_by.push(OrderByItem { expr, descending });
                if self.peek() == Some(&Token::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
        }

        // The two may come in any order.
        let mut limit = None;
        let mut offset = None;
        loop {
            if limit.is_none() && self.match_keyword("LIMIT") {
                limit = Some(self.parse_row_count("LIMIT")?);
            } else if offset.is_none() && self.match_keyword("OFFSET") {
                offset = Some(self.parse_row_count("OFFSET")?);
            } else {
                break;
            }
        }

        Ok(SelectQuery {
            distinct,
            projection,
            from,
            join: joins.next(),
            more_joins: joins.collect(),
            filter,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_row_count(&mut self, clause: &str) -> Result<usize> {
        match self.advance() {
            Some(Token::Number(n)) => n
                .parse::<usize>()
                .map_err(|_| CascadeError::SqlParse(format!("invalid {clause} value: {n}"))),
            other => Err(CascadeError::SqlParse(format!(
                "expected integer {clause}, got {other:?}"
            ))),
        }
    }

    /// Matches the words that start a join, up to and including `JOIN`.
    fn match_join(&mut self) -> Result<Option<JoinType>> {
        let outer = [
            ("LEFT", JoinType::Left),
            ("RIGHT", JoinType::Right),
            ("FULL", JoinType::Full),
        ];
        let mut join_type = JoinType::Inner;
        if let Some((_, outer)) = outer.into_iter().find(|(kw, _)| self.match_keyword(kw)) {
            join_type = outer;
            let _ = self.match_keyword("OUTER");
        } else if !self.match_keyword("INNER") {
            return Ok(self.match_keyword("JOIN").then_some(join_type));
        }
        self.expect_keyword("JOIN")?;
        Ok(Some(join_type))
    }

    /// Whether a subquery in parentheses comes next, rather than a column named `select`.
    fn at_subquery(&self) -> bool {
        self.peek() == Some(&Token::LParen)
            && matches!(self.tokens.get(self.pos + 1), Some(Token::Ident(s)) if s.eq_ignore_ascii_case("SELECT"))
            && matches!(
                self.tokens.get(self.pos + 2),
                Some(
                    Token::Ident(_)
                        | Token::Number(_)
                        | Token::Str(_)
                        | Token::Star
                        | Token::Minus
                        | Token::LParen
                )
            )
    }

    fn parse_subquery(&mut self) -> Result<Box<SelectQuery>> {
        self.expect_token(Token::LParen)?;
        let query = self.parse_select()?;
        self.expect_token(Token::RParen)?;
        Ok(Box::new(query))
    }

    fn parse_table_ref(&mut self) -> Result<TableRef> {
        let subquery = if self.at_subquery() {
            Some(self.parse_subquery()?)
        } else {
            None
        };
        let name = match subquery {
            Some(_) => String::new(),
            None => self.parse_ident()?,
        };
        let alias = if self.match_keyword("AS")
            || (matches!(self.peek(), Some(Token::Ident(_))) && !self.is_clause_keyword())
        {
            Some(self.parse_ident()?)
        } else {
            None
        };
        Ok(TableRef {
            name: match (&subquery, &alias) {
                (Some(_), Some(alias)) => alias.clone(),
                _ => name,
            },
            alias,
            subquery,
        })
    }

    fn parse_join(&mut self, join_type: JoinType) -> Result<JoinClause> {
        let table = self.parse_table_ref()?;
        self.expect_keyword("ON")?;
        let left_on = self.parse_additive()?;
        self.expect_token(Token::Eq)?;
        let right_on = self.parse_additive()?;
        Ok(JoinClause {
            join_type,
            table,
            left_on,
            right_on,
        })
    }

    fn parse_expr(&mut self) -> Result<Expr> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut left = self.parse_and()?;
        while self.match_keyword("OR") {
            let right = self.parse_and()?;
            left = Expr::BinaryOp {
                left: Box::new(left),
                op: BinaryOp::Or,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut left = self.parse_not()?;
        while self.match_keyword("AND") {
            let right = self.parse_not()?;
            left = Expr::BinaryOp {
                left: Box::new(left),
                op: BinaryOp::And,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if self.match_keyword("NOT") {
            let inner = self.parse_not()?;
            Ok(Expr::UnaryNot(Box::new(inner)))
        } else {
            self.parse_comparison()
        }
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let expr = self.parse_additive()?;

        if self.match_keyword("IS") {
            let negated = self.match_keyword("NOT");
            self.expect_keyword("NULL")?;
            return if negated {
                Ok(Expr::IsNotNull(Box::new(expr)))
            } else {
                Ok(Expr::IsNull(Box::new(expr)))
            };
        }

        if self.match_keyword("NOT") {
            return Ok(match self.parse_predicate_suffix(expr)? {
                Ok(predicate) => Expr::UnaryNot(Box::new(predicate)),
                Err(_) => {
                    return Err(CascadeError::SqlParse(format!(
                        "expected LIKE, IN or BETWEEN after NOT, got {:?}",
                        self.peek()
                    )));
                }
            });
        }
        let expr = match self.parse_predicate_suffix(expr)? {
            Ok(predicate) => return Ok(predicate),
            Err(expr) => expr,
        };

        let op = match self.peek() {
            Some(Token::Eq) => Some(BinaryOp::Eq),
            Some(Token::Neq) => Some(BinaryOp::Neq),
            Some(Token::Lt) => Some(BinaryOp::Lt),
            Some(Token::LtEq) => Some(BinaryOp::LtEq),
            Some(Token::Gt) => Some(BinaryOp::Gt),
            Some(Token::GtEq) => Some(BinaryOp::GtEq),
            _ => None,
        };

        if let Some(op) = op {
            self.advance();
            let right = self.parse_additive()?;
            Ok(Expr::BinaryOp {
                left: Box::new(expr),
                op,
                right: Box::new(right),
            })
        } else {
            Ok(expr)
        }
    }

    /// Parses `LIKE`, `BETWEEN` or `IN` and what follows it. Gives `expr` back as the inner
    /// `Err` if none of them comes next.
    fn parse_predicate_suffix(&mut self, expr: Expr) -> Result<std::result::Result<Expr, Expr>> {
        if self.match_keyword("LIKE") {
            let pattern = self.parse_additive()?;
            return Ok(Ok(Expr::Like {
                expr: Box::new(expr),
                pattern: Box::new(pattern),
            }));
        }

        if self.match_keyword("BETWEEN") {
            let low = self.parse_additive()?;
            self.expect_keyword("AND")?;
            let high = self.parse_additive()?;
            return Ok(Ok(Expr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
            }));
        }

        if self.match_keyword("IN") {
            let in_subquery = |query| Expr::InSubquery {
                expr: Box::new(expr.clone()),
                query,
                values: None,
            };
            if self.at_subquery() {
                return Ok(Ok(in_subquery(self.parse_subquery()?)));
            }
            self.expect_token(Token::LParen)?;
            let mut list = Vec::new();
            loop {
                list.push(self.parse_additive()?);
                if self.peek() == Some(&Token::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
            self.expect_token(Token::RParen)?;
            // More parentheses around a subquery change nothing.
            if let [Expr::ScalarSubquery(query)] = list.as_slice() {
                return Ok(Ok(in_subquery(query.clone())));
            }
            return Ok(Ok(Expr::InList {
                expr: Box::new(expr),
                list,
            }));
        }

        Ok(Err(expr))
    }

    /// Parses what follows `CASE`. `CASE x WHEN v` means `CASE WHEN x = v`.
    fn parse_case(&mut self) -> Result<Expr> {
        let operand = if self.match_keyword("WHEN") {
            None
        } else {
            let operand = self.parse_expr()?;
            self.expect_keyword("WHEN")?;
            Some(operand)
        };
        let mut branches = Vec::new();
        loop {
            let mut when = self.parse_expr()?;
            if let Some(operand) = &operand {
                when = Expr::BinaryOp {
                    left: Box::new(operand.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(when),
                };
            }
            self.expect_keyword("THEN")?;
            branches.push((when, self.parse_expr()?));
            if !self.match_keyword("WHEN") {
                break;
            }
        }
        let otherwise = if self.match_keyword("ELSE") {
            Some(Box::new(self.parse_expr()?))
        } else {
            None
        };
        self.expect_keyword("END")?;
        Ok(Expr::Case {
            branches,
            otherwise,
        })
    }

    /// Parses what follows `CAST`.
    fn parse_cast(&mut self) -> Result<Expr> {
        self.expect_token(Token::LParen)?;
        let expr = Box::new(self.parse_expr()?);
        self.expect_keyword("AS")?;
        let name = self.parse_ident()?.to_ascii_uppercase();
        let to = match name.as_str() {
            "SMALLINT" | "INT" | "INTEGER" | "BIGINT" => ColumnType::Int64,
            "REAL" | "FLOAT" | "DOUBLE" => {
                if name == "DOUBLE" {
                    let _ = self.match_keyword("PRECISION");
                }
                ColumnType::Float64
            }
            "VARCHAR" | "TEXT" | "STRING" => ColumnType::Utf8,
            "BOOLEAN" | "BOOL" => ColumnType::Bool,
            "TIMESTAMP" => ColumnType::TimestampUs,
            _ => {
                return Err(CascadeError::SqlParse(format!(
                    "unsupported type '{name}' in CAST"
                )));
            }
        };
        self.expect_token(Token::RParen)?;
        Ok(Expr::Cast { expr, to })
    }

    fn parse_additive(&mut self) -> Result<Expr> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = match self.peek() {
                Some(Token::Plus) => BinaryOp::Add,
                Some(Token::Minus) => BinaryOp::Sub,
                _ => break,
            };
            self.advance();
            let right = self.parse_multiplicative()?;
            left = Expr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr> {
        let mut left = self.parse_primary()?;
        loop {
            let op = match self.peek() {
                Some(Token::Star) => BinaryOp::Mul,
                Some(Token::Slash) => BinaryOp::Div,
                _ => break,
            };
            self.advance();
            let right = self.parse_primary()?;
            left = Expr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        if self.match_operator_keyword("CASE") {
            return self.parse_case();
        }
        if self.at_subquery() {
            return Ok(Expr::ScalarSubquery(self.parse_subquery()?));
        }
        // The tokenizer cannot tell a sign from a subtraction after a word such as THEN.
        if self.peek() == Some(&Token::Minus)
            && let Some(Token::Number(n)) = self.tokens.get(self.pos + 1)
        {
            let negative = Token::Number(format!("-{n}"));
            self.pos += 1;
            self.tokens[self.pos] = negative;
        }
        match self.advance() {
            Some(Token::Star) => Ok(Expr::Wildcard),
            Some(Token::Str(s)) => Ok(Expr::Literal(Scalar::Utf8(s))),
            Some(Token::Number(n)) => {
                if n.contains('.') {
                    let v = n.parse::<f64>().map_err(|_| {
                        CascadeError::SqlParse(format!("invalid float literal: {n}"))
                    })?;
                    Ok(Expr::Literal(Scalar::Float64(OrderedF64(v))))
                } else {
                    let v = n.parse::<i64>().map_err(|_| {
                        CascadeError::SqlParse(format!("invalid integer literal: {n}"))
                    })?;
                    Ok(Expr::Literal(Scalar::Int64(v)))
                }
            }
            Some(Token::LParen) => {
                let inner = self.parse_expr()?;
                self.expect_token(Token::RParen)?;
                Ok(inner)
            }
            Some(Token::Ident(ident)) => {
                let upper = ident.to_ascii_uppercase();
                match upper.as_str() {
                    "TRUE" => return Ok(Expr::Literal(Scalar::Bool(true))),
                    "FALSE" => return Ok(Expr::Literal(Scalar::Bool(false))),
                    "NULL" => return Ok(Expr::Literal(Scalar::Null)),
                    _ => {}
                }

                if upper == "EXISTS" && self.at_subquery() {
                    return Ok(Expr::Exists(self.parse_subquery()?));
                }
                if upper == "CAST" && self.peek() == Some(&Token::LParen) {
                    return self.parse_cast();
                }
                if self.peek() == Some(&Token::LParen) {
                    let func = match upper.as_str() {
                        "COUNT" => SqlAggFunc::Count,
                        "SUM" => SqlAggFunc::Sum,
                        "AVG" => SqlAggFunc::Avg,
                        "MIN" => SqlAggFunc::Min,
                        "MAX" => SqlAggFunc::Max,
                        other => {
                            return Err(CascadeError::SqlParse(format!(
                                "unsupported SQL function '{other}'"
                            )));
                        }
                    };
                    self.advance(); // '('
                    let distinct = self.match_operator_keyword("DISTINCT");
                    if distinct && self.peek() == Some(&Token::Star) {
                        return Err(CascadeError::SqlParse(format!(
                            "{func}(DISTINCT *) is not supported; name a column"
                        )));
                    }
                    let arg = if self.peek() == Some(&Token::Star) {
                        self.advance();
                        None
                    } else {
                        Some(Box::new(self.parse_expr()?))
                    };
                    self.expect_token(Token::RParen)?;
                    Ok(Expr::Aggregate {
                        func,
                        distinct,
                        arg,
                    })
                } else {
                    Ok(Expr::Column(ident))
                }
            }
            other => Err(CascadeError::SqlParse(format!(
                "unexpected token in expression: {other:?}"
            ))),
        }
    }
}
