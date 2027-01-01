//! What the device says of itself and of its tasks, checked as a service of the product does.

use super::device::Device;
use super::host::{Host, PRODUCT, TENANT};
use super::renew;
use byok_device::assertions::{AssertionError, Assertions, LIFETIME, TaskAssertions};
use byok_device::identity::{Identity, IdentityError};
use byok_kernel::AttemptId;
use byok_wire::proof::{AgentRef, DeviceKeyRow, ExpectedBinding, VerifyError};
use byok_wire::v10::common::ToolsetId;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

const API: &str = "example-api";
const TOOLS: &str = "example-tools";

fn assertions(identity: &Arc<Identity>, audiences: &[&str]) -> Option<Assertions> {
    let audiences = audiences.iter().map(|&audience| audience.to_owned());
    Assertions::new(identity.clone(), audiences).ok()
}

fn tasks(assertions: &Assertions) -> TaskAssertions {
    let agent = AgentRef {
        agent_id: "agent".to_owned(),
        profile_revision: "7".to_owned(),
    };
    let task = AttemptId::new("task").unwrap();
    assertions.for_task(&task, agent).unwrap()
}

#[tokio::test]
async fn a_service_of_the_product_knows_the_installation_and_the_task() {
    let (host, device) = (Host::start(), Device::new());
    let identity = Arc::new(device.open(&host.url));
    identity.pair(&host.code()).await.unwrap();
    let (id, public_key, _) = host.state().devices[0].clone();
    let row = DeviceKeyRow {
        tenant_id: TENANT,
        product_id: PRODUCT,
        device_id: &id,
        public_key: &public_key,
        proof_key_id: "",
        proof_key_epoch: 0,
        revoked: false,
    };
    let expected = |audience| ExpectedBinding {
        issuer: &host.url,
        product_id: PRODUCT,
        audience,
    };
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let now = || now().as_millis() as i64;
    let most = LIFETIME.as_millis() as u64;

    let assertions = assertions(&identity, &[API, TOOLS]).unwrap();
    let own = assertions.device(API).unwrap();
    own.verify(&expected(API), &row, now(), most).unwrap();
    let elsewhere = own.verify(&expected(TOOLS), &row, now(), most);
    assert_eq!(elsewhere, Err(VerifyError::Audience));
    let later = own.verify(&expected(API), &row, now() + most as i64, most);
    assert_eq!(later, Err(VerifyError::Expired));

    let task = tasks(&assertions);
    let tool = task.toolset(ToolsetId::new("search").unwrap());
    let (first, second) = (tool.issue(TOOLS).unwrap(), tool.issue(TOOLS).unwrap());
    first.verify(&expected(TOOLS), &row, now(), most).unwrap();
    let claims = first.claims();
    assert_eq!(claims.task_id, "task");
    assert_eq!(claims.agent_ref.agent_id, "agent");
    assert_eq!(claims.agent_ref.profile_revision, "7");
    assert_eq!(claims.toolset_id, "search");
    assert_ne!(claims.jti, second.claims().jti);
}

#[tokio::test]
async fn nothing_is_signed_without_the_right_to_it() {
    let (host, device) = (Host::start(), Device::new());
    let identity = Arc::new(device.open(&host.url));
    let speaker = assertions(&identity, &[API]).unwrap();
    let unpaired = speaker.device(API).unwrap_err();
    assert!(matches!(
        unpaired,
        AssertionError::Identity(IdentityError::Unpaired)
    ));
    identity.pair(&host.code()).await.unwrap();

    let task = tasks(&speaker);
    let tool = task.toolset(ToolsetId::new("search").unwrap());
    // Neither a part of a name nor more than it counts.
    for audience in ["", "example", "example-api.example.com", "Example-Api"] {
        let refused = speaker.device(audience).unwrap_err();
        assert!(matches!(refused, AssertionError::Audience));
        let refused = tool.issue(audience).unwrap_err();
        assert!(matches!(refused, AssertionError::Audience));
    }
    // Two callers that never let go of the task do not keep it alive.
    let (signs, signed) = mpsc::channel();
    let callers = [(); 2].map(|()| {
        let (tool, signs) = (tool.clone(), signs.clone());
        thread::spawn(move || {
            while tool.issue(API).is_ok() {
                let _ = signs.send(());
            }
        })
    });
    for _ in 0..10 {
        signed.recv().unwrap();
    }
    drop(task);
    let refused = tool.issue(API).unwrap_err();
    assert!(matches!(refused, AssertionError::TaskOver));
    for caller in callers {
        caller.join().unwrap();
    }

    let task = tasks(&speaker);
    let earlier = task.toolset(ToolsetId::new("search").unwrap());
    identity.unpair().await.unwrap();
    identity.pair(&host.code()).await.unwrap();
    let refused = earlier.issue(API).unwrap_err();
    assert!(matches!(refused, AssertionError::OtherPairing));

    let task = tasks(&speaker);
    let tool = task.toolset(ToolsetId::new("search").unwrap());
    tool.issue(API).unwrap();
    host.state().devices.clear();
    renew(&identity).await.unwrap_err();
    for refused in [
        speaker.device(API).unwrap_err(),
        tool.issue(API).unwrap_err(),
    ] {
        let AssertionError::Identity(IdentityError::Revoked) = refused else {
            panic!("{refused:?}")
        };
    }

    let long = "a".repeat(257);
    for refused in [&["a", "a"][..], &[""], &[" a"], &[&long]] {
        assert!(assertions(&identity, refused).is_none(), "{refused:?}");
    }
}
