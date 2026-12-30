//! Dynamic `ChannelRegistry` mapping channel type names to `AdapterFactory` builders
//! (`Phase 1` core + `Phase 2` domestic IM + `Phase 3` international & community IM).

use std::collections::HashMap;
use std::sync::Arc;

use crate::PartnerError;
use crate::adapter::{AdapterFactory, ChannelAdapter};
#[cfg(feature = "domestic")]
use crate::adapters::agent_wechat::AgentWechatAdapterFactory;
#[cfg(feature = "domestic")]
use crate::adapters::dingtalk::DingTalkAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::discord::DiscordAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::email::EmailAdapterFactory;
#[cfg(feature = "domestic")]
use crate::adapters::feishu::FeishuAdapterFactory;
#[cfg(feature = "matrix")]
use crate::adapters::matrix::MatrixAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::mattermost::MattermostAdapterFactory;
use crate::adapters::mock::MockAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::msteams::MsTeamsAdapterFactory;
#[cfg(feature = "domestic")]
use crate::adapters::napcat::NapCatAdapterFactory;
#[cfg(feature = "domestic")]
use crate::adapters::qq::QqAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::slack::SlackAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::telegram::TelegramAdapterFactory;
use crate::adapters::webhook::WebhookAdapterFactory;
#[cfg(feature = "domestic")]
use crate::adapters::wecom::WeComAdapterFactory;
#[cfg(feature = "domestic")]
use crate::adapters::weixin::WeixinAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::whatsapp::WhatsAppAdapterFactory;
#[cfg(feature = "international")]
use crate::adapters::zulip::ZulipAdapterFactory;
use crate::protocol::ChannelAccountConfig;

/// Registry of available channel adapter factories.
#[derive(Default)]
pub struct ChannelRegistry {
    factories: HashMap<&'static str, Arc<dyn AdapterFactory>>,
}

impl ChannelRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a registry pre-populated with all compiled built-in adapters (17 total with default features).
    pub fn with_defaults() -> Self {
        let mut reg = Self::new();
        #[cfg(feature = "domestic")]
        {
            reg.register(Arc::new(AgentWechatAdapterFactory));
            reg.register(Arc::new(FeishuAdapterFactory));
            reg.register(Arc::new(DingTalkAdapterFactory));
            reg.register(Arc::new(WeComAdapterFactory));
            reg.register(Arc::new(WeixinAdapterFactory));
            reg.register(Arc::new(QqAdapterFactory));
            reg.register(Arc::new(NapCatAdapterFactory));
        }
        #[cfg(feature = "international")]
        {
            reg.register(Arc::new(TelegramAdapterFactory));
            reg.register(Arc::new(DiscordAdapterFactory));
            reg.register(Arc::new(SlackAdapterFactory));
            reg.register(Arc::new(MattermostAdapterFactory));
            reg.register(Arc::new(ZulipAdapterFactory));
            reg.register(Arc::new(MsTeamsAdapterFactory));
            reg.register(Arc::new(EmailAdapterFactory));
            reg.register(Arc::new(WhatsAppAdapterFactory));
        }
        #[cfg(feature = "matrix")]
        reg.register(Arc::new(MatrixAdapterFactory));
        reg.register(Arc::new(WebhookAdapterFactory));
        reg.register(Arc::new(MockAdapterFactory::new()));
        reg
    }

    pub fn register(&mut self, factory: Arc<dyn AdapterFactory>) {
        self.factories.insert(factory.channel_type(), factory);
    }

    pub fn supported_types(&self) -> Vec<&'static str> {
        let mut types: Vec<&'static str> = self.factories.keys().copied().collect();
        types.sort_unstable();
        types
    }

    pub fn has(&self, channel_type: &str) -> bool {
        let key = channel_type.trim().to_ascii_lowercase();
        self.factories.contains_key(key.as_str())
    }

    /// Instantiate a configured channel adapter if a matching factory is registered.
    pub fn build_adapter(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Option<Arc<dyn ChannelAdapter>>, PartnerError> {
        let key = config.channel_type.trim().to_ascii_lowercase();
        let Some(factory) = self.factories.get(key.as_str()) else {
            return Ok(None);
        };
        factory.build(config).map(Some)
    }
}
