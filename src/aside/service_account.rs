// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// See the License at http://www.apache.org/licenses/LICENSE-2.0
// Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

//! Service accounts and their federated credentials.
//!
//! ```text
//! CREATE SERVICE ACCOUNT [IF NOT EXISTS] <name> [COMMENT '<text>']
//! DROP SERVICE ACCOUNT [IF EXISTS] <name>
//! COMMENT ON SERVICE ACCOUNT <name> IS '<text>' | NULL
//! ALTER SERVICE ACCOUNT <name> ADD FEDERATED CREDENTIAL
//!     PROVIDER '<provider>' SUBJECT '<subject>' [LABEL '<label>']
//!     [WITH ( <key> = '<value>' [, ...] )]
//! ALTER SERVICE ACCOUNT <name> DROP CREDENTIAL '<credential id>'
//! SHOW SERVICE ACCOUNTS
//! SHOW CREDENTIALS FOR SERVICE ACCOUNT <name>
//! ```
//!
//! A service account is an identity, not a relation: it belongs to a billing
//! account, has no workspace, and is held by the deployment's identity service.
//! So the account name is a single identifier, never a dotted name, and nothing
//! here is a value slot - which account a statement acts on, and which
//! provider a credential trusts, are the statement's shape, not runtime data.
//!
//! The parse claims the statement and checks its SHAPE only. What a provider
//! is, what a subject looks like for it, and which `WITH` keys it takes are the
//! planner's (`opteryx.managers.service_accounts`), which is where the
//! `branch`/`workflow` spellings are turned into the claims the identity
//! service matches. Keys are carried exactly as written, lowercased, so the
//! planner's refusal can name the key the reader wrote.
//!
//! `COMMENT ON` and `SHOW` are both sqlparser's for other objects. This claims
//! them only when `SERVICE ACCOUNT(S)` / `CREDENTIALS FOR` follows, and rewinds
//! otherwise.

use std::collections::BTreeSet;

use serde::Serialize;

use sqlparser::ast::Ident;
use sqlparser::parser::ParserError;
use sqlparser::tokenizer::Token;

use super::cursor::{grammar_error, Cursor};
use super::OpteryxOnly;

const CREATE_GRAMMAR: &str = "Expected: **CREATE SERVICE ACCOUNT** [**IF NOT \
EXISTS**] <name> [**COMMENT** '<text>']. The name is one identifier: a service \
account belongs to a billing account, not to a workspace.";

const DROP_GRAMMAR: &str = "Expected: **DROP SERVICE ACCOUNT** [**IF EXISTS**] <name>.";

const COMMENT_GRAMMAR: &str =
    "Expected: **COMMENT ON SERVICE ACCOUNT** <name> **IS** '<text>' | **NULL**.";

const ALTER_GRAMMAR: &str = "Expected: **ALTER SERVICE ACCOUNT** <name> **ADD \
FEDERATED CREDENTIAL PROVIDER** '<provider>' **SUBJECT** '<subject>' [**LABEL** \
'<label>'] [**WITH** (<key> = '<value>', ...)], or **ALTER SERVICE ACCOUNT** \
<name> **DROP CREDENTIAL** '<credential id>'.";

const SHOW_ACCOUNTS_GRAMMAR: &str = "Expected: **SHOW SERVICE ACCOUNTS**.";

const SHOW_CREDENTIALS_GRAMMAR: &str =
    "Expected: **SHOW CREDENTIALS FOR SERVICE ACCOUNT** <name>.";

const DUPLICATE_KEY: &str =
    "Each **WITH** key may be given once in **ADD FEDERATED CREDENTIAL**.";

#[derive(Debug, Serialize)]
pub struct CreateServiceAccount {
    pub name: Ident,
    pub if_not_exists: bool,
    pub comment: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DropServiceAccount {
    pub name: Ident,
    pub if_exists: bool,
}

/// `comment` is `None` for `IS NULL`, which clears it.
#[derive(Debug, Serialize)]
pub struct CommentOnServiceAccount {
    pub name: Ident,
    pub comment: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CredentialConstraint {
    /// Lowercased, as written - `branch` stays `branch` here.
    pub key: String,
    pub value: String,
}

#[derive(Debug, Serialize)]
pub struct AddFederatedCredential {
    pub name: Ident,
    pub provider: String,
    pub subject: String,
    pub label: Option<String>,
    pub constraints: Vec<CredentialConstraint>,
}

#[derive(Debug, Serialize)]
pub struct DropServiceAccountCredential {
    pub name: Ident,
    pub credential_id: String,
}

#[derive(Debug, Serialize)]
pub struct ShowServiceAccounts {}

#[derive(Debug, Serialize)]
pub struct ShowServiceAccountCredentials {
    pub name: Ident,
}

pub fn parse(cursor: &mut Cursor) -> Result<Option<OpteryxOnly>, ParserError> {
    let start = cursor.index();

    if cursor.take_word("CREATE") {
        if !cursor.take_words(&["SERVICE", "ACCOUNT"]) {
            cursor.seek(start);
            return Ok(None);
        }
        let if_not_exists = cursor.take_words(&["IF", "NOT", "EXISTS"]);
        let name = cursor.identifier(CREATE_GRAMMAR)?;
        let comment = if cursor.take_word("COMMENT") {
            Some(cursor.string_literal(CREATE_GRAMMAR)?)
        } else {
            None
        };
        end_of_statement(cursor, CREATE_GRAMMAR)?;
        return Ok(Some(OpteryxOnly::CreateServiceAccount(CreateServiceAccount {
            name,
            if_not_exists,
            comment,
        })));
    }

    if cursor.take_word("DROP") {
        if !cursor.take_words(&["SERVICE", "ACCOUNT"]) {
            cursor.seek(start);
            return Ok(None);
        }
        let if_exists = cursor.take_words(&["IF", "EXISTS"]);
        let name = cursor.identifier(DROP_GRAMMAR)?;
        end_of_statement(cursor, DROP_GRAMMAR)?;
        return Ok(Some(OpteryxOnly::DropServiceAccount(DropServiceAccount {
            name,
            if_exists,
        })));
    }

    if cursor.take_word("COMMENT") {
        if !cursor.take_words(&["ON", "SERVICE", "ACCOUNT"]) {
            cursor.seek(start);
            return Ok(None);
        }
        let name = cursor.identifier(COMMENT_GRAMMAR)?;
        cursor.expect_word("IS", COMMENT_GRAMMAR)?;
        let comment = if cursor.take_word("NULL") {
            None
        } else {
            Some(cursor.string_literal(COMMENT_GRAMMAR)?)
        };
        end_of_statement(cursor, COMMENT_GRAMMAR)?;
        return Ok(Some(OpteryxOnly::CommentOnServiceAccount(CommentOnServiceAccount {
            name,
            comment,
        })));
    }

    if cursor.take_word("ALTER") {
        if !cursor.take_words(&["SERVICE", "ACCOUNT"]) {
            cursor.seek(start);
            return Ok(None);
        }
        let name = cursor.identifier(ALTER_GRAMMAR)?;
        if cursor.take_words(&["ADD", "FEDERATED", "CREDENTIAL"]) {
            return Ok(Some(OpteryxOnly::AddFederatedCredential(add_federated(
                cursor, name,
            )?)));
        }
        if cursor.take_words(&["DROP", "CREDENTIAL"]) {
            let credential_id = cursor.string_literal(ALTER_GRAMMAR)?;
            end_of_statement(cursor, ALTER_GRAMMAR)?;
            return Ok(Some(OpteryxOnly::DropServiceAccountCredential(
                DropServiceAccountCredential {
                    name,
                    credential_id,
                },
            )));
        }
        return Err(grammar_error(ALTER_GRAMMAR));
    }

    if cursor.take_word("SHOW") {
        if cursor.take_words(&["SERVICE", "ACCOUNTS"]) {
            end_of_statement(cursor, SHOW_ACCOUNTS_GRAMMAR)?;
            return Ok(Some(OpteryxOnly::ShowServiceAccounts(ShowServiceAccounts {})));
        }
        if cursor.take_words(&["CREDENTIALS", "FOR"]) {
            if !cursor.take_words(&["SERVICE", "ACCOUNT"]) {
                return Err(grammar_error(SHOW_CREDENTIALS_GRAMMAR));
            }
            let name = cursor.identifier(SHOW_CREDENTIALS_GRAMMAR)?;
            end_of_statement(cursor, SHOW_CREDENTIALS_GRAMMAR)?;
            return Ok(Some(OpteryxOnly::ShowServiceAccountCredentials(
                ShowServiceAccountCredentials { name },
            )));
        }
        cursor.seek(start);
        return Ok(None);
    }

    Ok(None)
}

fn add_federated(cursor: &mut Cursor, name: Ident) -> Result<AddFederatedCredential, ParserError> {
    cursor.expect_word("PROVIDER", ALTER_GRAMMAR)?;
    let provider = cursor.string_literal(ALTER_GRAMMAR)?;
    cursor.expect_word("SUBJECT", ALTER_GRAMMAR)?;
    // A subject is an id the provider issues - for GitHub and Google a number.
    // Written quoted or bare; either way it is carried as text, because it is
    // matched as the claim's text and a number would lose leading zeros.
    let subject = match cursor.peek().map(|t| &t.token) {
        Some(Token::SingleQuotedString(value)) => value.clone(),
        Some(Token::Number(digits, _)) => digits.clone(),
        _ => return Err(grammar_error(ALTER_GRAMMAR)),
    };
    cursor.advance(1);
    let label = if cursor.take_word("LABEL") {
        Some(cursor.string_literal(ALTER_GRAMMAR)?)
    } else {
        None
    };

    let mut constraints: Vec<CredentialConstraint> = Vec::new();
    if cursor.take_word("WITH") {
        if !cursor.take_token(&Token::LParen) {
            return Err(grammar_error(ALTER_GRAMMAR));
        }
        let mut seen: BTreeSet<String> = BTreeSet::new();
        loop {
            let key = match cursor.peek().map(|t| &t.token) {
                Some(Token::Word(word)) => word.value.to_lowercase(),
                _ => return Err(grammar_error(ALTER_GRAMMAR)),
            };
            cursor.advance(1);
            if !cursor.take_token(&Token::Eq) {
                return Err(grammar_error(ALTER_GRAMMAR));
            }
            let value = cursor.string_literal(ALTER_GRAMMAR)?;
            if !seen.insert(key.clone()) {
                return Err(grammar_error(DUPLICATE_KEY));
            }
            constraints.push(CredentialConstraint { key, value });
            if cursor.take_token(&Token::Comma) {
                continue;
            }
            if cursor.take_token(&Token::RParen) {
                break;
            }
            return Err(grammar_error(ALTER_GRAMMAR));
        }
    }

    end_of_statement(cursor, ALTER_GRAMMAR)?;
    Ok(AddFederatedCredential {
        name,
        provider,
        subject,
        label,
        constraints,
    })
}

fn end_of_statement(cursor: &Cursor, grammar: &str) -> Result<(), ParserError> {
    if cursor.at_end() || cursor.peek_is(&Token::SemiColon) {
        Ok(())
    } else {
        Err(grammar_error(grammar))
    }
}
