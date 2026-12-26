// SPDX-FileCopyrightText: LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};

/// Our claims struct, it needs to derive `Serialize` and/or `Deserialize`
#[derive(Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Claims {
    pub sub: String,
    pub group: String,
    pub exp: usize,
}

/// Claims written by token issuers that also carry the workspace role used by
/// MCP gateways. `Claims` intentionally keeps its historical shape so existing
/// decoders and callers do not need to know about the extra field.
#[derive(Serialize)]
struct ClaimsWithRole<'a> {
    sub: &'a str,
    group: &'a str,
    exp: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<&'a str>,
}

pub struct JwtServer {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
}

impl JwtServer {
    pub fn new(secret: &str) -> Self {
        Self {
            encoding_key: EncodingKey::from_secret(secret.as_bytes()),
            decoding_key: DecodingKey::from_secret(secret.as_bytes()),
        }
    }

    pub fn create_token(
        &self,
        claims: &Claims,
    ) -> Result<String, jsonwebtoken::errors::Error> {
        info!("claims is: {:?}", claims);
        encode(&Header::default(), &claims, &self.encoding_key)
    }

    /// Sign the historical claims plus an optional `role` claim for consumers
    /// such as the MCP gateway. LakeSoul's own token verifier ignores the
    /// extra claim.
    pub fn create_token_with_role(
        &self,
        claims: &Claims,
        role: Option<&str>,
    ) -> Result<String, jsonwebtoken::errors::Error> {
        let payload = ClaimsWithRole {
            sub: &claims.sub,
            group: &claims.group,
            exp: claims.exp,
            role,
        };
        info!("claims is: {:?}", claims);
        encode(&Header::default(), &payload, &self.encoding_key)
    }

    pub fn decode_token(
        &self,
        token: &str,
    ) -> Result<Claims, jsonwebtoken::errors::Error> {
        info!("decoding token");
        let data = decode::<Claims>(token, &self.decoding_key, &Validation::default())?;
        Ok(data.claims)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jwt::JwtServer;
    use crate::metadata_client::MetaDataClient;
    use chrono::Days;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_verify_token() {
        let metadata_client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let jwt_server = JwtServer::new(metadata_client.get_client_secret().as_str());
        {
            // basic
            let claims = Claims {
                sub: "lake-iam-001".to_string(),
                group: "lake-czods".to_string(),
                exp: chrono::Utc::now()
                    .checked_add_days(Days::new(1))
                    .unwrap()
                    .timestamp() as usize,
            };
            let token = jwt_server.create_token(&claims).unwrap();
            let decoded_claims = jwt_server.decode_token(token.as_str()).unwrap();
            assert_eq!(claims, decoded_claims);

            let token = jwt_server
                .create_token_with_role(&claims, Some("readwrite"))
                .unwrap();
            let decoded_claims = jwt_server.decode_token(token.as_str()).unwrap();
            assert_eq!(claims, decoded_claims);
        }
        {
            // expired
            let claims = Claims {
                sub: "lake-iam-001".to_string(),
                group: "lake-czods".to_string(),
                exp: 123412341,
            };
            let token = jwt_server.create_token(&claims).unwrap();
            let decoded_claims = jwt_server.decode_token(token.as_str());
            assert!(decoded_claims.is_err());
        }
    }

    #[tokio::test]
    async fn test_verify_token_expired() {
        let metadata_client = Arc::new(MetaDataClient::from_env().await.unwrap());
        let jwt_server = JwtServer::new(metadata_client.get_client_secret().as_str());
        // Mint the token here instead of pinning one whose `exp` is a fixed
        // instant: a hard-coded fixture is a time bomb that starts failing the
        // moment its `exp` passes, and the assertion has to match the name --
        // an expired token must be rejected.
        let claims = Claims {
            sub: "Admin".to_string(),
            group: "lake-public".to_string(),
            exp: chrono::Utc::now()
                .checked_sub_days(Days::new(1))
                .unwrap()
                .timestamp() as usize,
        };
        let token = jwt_server.create_token(&claims).unwrap();
        let error = jwt_server
            .decode_token(&token)
            .expect_err("an expired token must be rejected");
        assert!(
            matches!(
                error.kind(),
                jsonwebtoken::errors::ErrorKind::ExpiredSignature
            ),
            "an expired token must be rejected for its expiry, got {error}"
        );
    }
}
