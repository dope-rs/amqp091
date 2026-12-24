#[derive(Clone)]
pub struct Login {
    pub user: String,
    pub password: zeroize::Zeroizing<String>,
}
