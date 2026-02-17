use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use alloy::providers::Provider;
use alloy::primitives::Address;
use tokio::sync::Mutex;
use anyhow::{Result, anyhow};
use tracing::{info, warn};

pub struct NonceManager {
    current_nonce: AtomicU64,
    pending_count: AtomicU64,
    max_pending: u64,
    lock: Mutex<()>,
    provider: Arc<dyn Provider>,
    address: Address,
}

impl NonceManager {
    pub async fn new(provider: Arc<dyn Provider>, address: Address) -> Result<Self> {
        let nonce = provider.get_transaction_count(address, None).await?;
        let nonce_u64 = nonce.to::<u64>();
        info!("Initial nonce: {}", nonce_u64);
        
        Ok(Self {
            current_nonce: AtomicU64::new(nonce_u64),
            pending_count: AtomicU64::new(0),
            max_pending: 20,
            lock: Mutex::new(()),
            provider,
            address,
        })
    }
    
    pub async fn next_nonce(&self) -> Result<u64> {
        let pending = self.pending_count.load(Ordering::SeqCst);
        if pending >= self.max_pending {
            return Err(anyhow!("Too many pending transactions: {}", pending));
        }
        
        let _guard = self.lock.lock().await;
        let nonce = self.current_nonce.fetch_add(1, Ordering::SeqCst);
        self.pending_count.fetch_add(1, Ordering::SeqCst);
        
        Ok(nonce)
    }
    
    pub fn confirm_used(&self) {
        self.pending_count.fetch_sub(1, Ordering::SeqCst);
    }
    
    pub async fn handle_error(&self, error_msg: &str) -> Result<()> {
        if error_msg.contains("nonce too low") || error_msg.contains("replacement transaction underpriced") {
            let _guard = self.lock.lock().await;
            let chain_nonce = self.provider.get_transaction_count(self.address, None).await?;
            let chain_u64 = chain_nonce.to::<u64>();
            let current = self.current_nonce.load(Ordering::SeqCst);
            
            if chain_u64 > current {
                warn!("Resetting nonce from {} to {} (chain)", current, chain_u64);
                self.current_nonce.store(chain_u64, Ordering::SeqCst);
            }
            
            self.pending_count.store(0, Ordering::SeqCst);
        }
        Ok(())
    }
}
