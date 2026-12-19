use std::collections::{HashMap, HashSet};
use tokio::sync::{mpsc, oneshot};
use crate::manager::ConnId;

pub enum RouteCmd {
    Subscribe{conn_id: u64, topic: String},
    Unsubscribe{conn_id: u64, topic: String},
    Move{conn_id: u64},
    Match {
        topic: String,
        reply: oneshot::Sender<Vec<u64>>
    },
    List {
        reply: oneshot::Sender<Vec<(String, Vec<ConnId>)>>,
    },
}

#[derive(Debug, Clone)]
pub struct Route {
    tx: mpsc::Sender<RouteCmd>
}

impl Route {
    pub fn start() -> Self {
        let (tx, mut rx) = mpsc::channel(1024);
        tokio::spawn(async move {
            let mut subs: HashMap<String, HashSet<u64>> = HashMap::new();

            while let Some(cmd) = rx.recv().await {
                match cmd {
                    RouteCmd::Subscribe {conn_id, topic} => {
                        subs.entry(topic).or_default().insert(conn_id);
                    },
                    RouteCmd::Unsubscribe {conn_id, topic} => {
                        subs.entry(topic).or_default().remove(&conn_id);
                    },
                    RouteCmd::Move {conn_id} => {
                        for set in subs.values_mut() {set.remove(&conn_id);}
                    }
                    RouteCmd::Match {topic, reply} => {
                        let ids = subs.get(&topic)
                            .map(|x| x.iter().copied().collect())
                            .unwrap_or_default();
                        let _ = reply.send(ids);
                    }
                    RouteCmd::List { reply } => {
                        let snapshot: Vec<(String, Vec<ConnId>)> = subs
                            .iter()
                            .map(|(topic, set)| {
                                (topic.clone(), set.iter().copied().collect())
                            })
                            .collect();
                        let _ = reply.send(snapshot);
                    }
                }
            }
        });

        Self {tx}
    }

    // pub async fn subscribe(&self, conn_id: u64, topic: String) {
    //     let _ = self.tx.send(RouteCmd::Subscribe {conn_id, topic});
    // }
    //
    // pub async fn unsubscribe(&self, conn_id: u64, topic: String) {
    //     let _ = self.tx.send(RouteCmd::Unsubscribe {conn_id, topic });
    // }

    pub async fn remove_conn(&self, conn_id:u64) {
        let _ = self.tx.send(RouteCmd::Move {conn_id});
    }

    // pub async fn match_topic(&self, topic: String) -> Vec<u64> {
    //     let (tx, rx) = oneshot::channel();
    //     if self.tx.send(RouteCmd::Match {topic, reply: tx}).await.is_err() {
    //         return vec![]
    //     }
    //     rx.await.unwrap_or_default()
    // }

    pub async fn list(&self) -> Vec<(String, Vec<ConnId>)> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(RouteCmd::List { reply: tx }).await.is_err() {
            return vec![];
        }
        rx.await.unwrap_or_default()
    }
}
