use cascade_core::{CascadeError, OrderedF64, Result, Scalar};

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
                    return Err(CascadeError::SqlParse("unterminated string literal".to_string()));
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
    Explain {
        analyze: bool,
        query: SelectQuery,
    },
}

#[derive(Clone, Debug)]
pub struct SelectItem {
    pub expr: Expr,
    pub alias: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TableRef {
    pub name: String,
    pub alias: Option<String>,
}

#[derive(Clone, Debug)]
pub struct JoinClause {
    pub join_type: JoinType,
    pub table: TableRef,
    pub left_on: Expr,
    pub right_on: Expr,
}

#[derive(Clone, Debug)]
pub struct OrderByItem {
    pub expr: Expr,
    pub descending: bool,
}

#[derive(Clone, Debug)]
pub struct SelectQuery {
    pub projection: Vec<SelectItem>,
    pub from: TableRef,
    pub join: Option<JoinClause>,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<usize>,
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
                "FROM" | "WHERE" | "GROUP" | "HAVING" | "ORDER" | "LIMIT" | "INNER" | "LEFT" | "JOIN" | "ON"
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

        let join = if self.match_keyword("INNER") {
            self.expect_keyword("JOIN")?;
            Some(self.parse_join(JoinType::Inner)?)
        } else if self.match_keyword("LEFT") {
            let _ = self.match_keyword("OUTER");
            self.expect_keyword("JOIN")?;
            Some(self.parse_join(JoinType::Left)?)
        } else if self.match_keyword("JOIN") {
            Some(self.parse_join(JoinType::Inner)?)
        } else {
            None
        };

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

        let limit = if self.match_keyword("LIMIT") {
            match self.advance() {
                Some(Token::Number(n)) => Some(n.parse::<usize>().map_err(|_| {
                    CascadeError::SqlParse(format!("invalid LIMIT value: {n}"))
                })?),
                other => {
                    return Err(CascadeError::SqlParse(format!(
                        "expected integer LIMIT, got {other:?}"
                    )));
                }
            }
        } else {
            None
        };

        Ok(SelectQuery {
            projection,
            from,
            join,
            filter,
            group_by,
            having,
            order_by,
            limit,
        })
    }

    fn parse_table_ref(&mut self) -> Result<TableRef> {
        let name = self.parse_ident()?;
        let alias = if self.match_keyword("AS")
            || (matches!(self.peek(), Some(Token::Ident(_))) && !self.is_clause_keyword())
        {
            Some(self.parse_ident()?)
        } else {
            None
        };
        Ok(TableRef { name, alias })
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

        if self.match_keyword("BETWEEN") {
            let low = self.parse_additive()?;
            self.expect_keyword("AND")?;
            let high = self.parse_additive()?;
            return Ok(Expr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
            });
        }

        if self.match_keyword("IN") {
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
            return Ok(Expr::InList {
                expr: Box::new(expr),
                list,
            });
        }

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
                    let arg = if self.peek() == Some(&Token::Star) {
                        self.advance();
                        None
                    } else {
                        Some(Box::new(self.parse_expr()?))
                    };
                    self.expect_token(Token::RParen)?;
                    Ok(Expr::Aggregate { func, arg })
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
