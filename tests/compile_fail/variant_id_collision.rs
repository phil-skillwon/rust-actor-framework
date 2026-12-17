use raf::Protocol;

#[derive(Protocol)]
#[protocol(name = "test.collision")]
enum CollisionProtocol {
    #[variant(id = 42)]
    Alpha,
    #[variant(id = 42)]
    Beta,
}

fn main() {}
