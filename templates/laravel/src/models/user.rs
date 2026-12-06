use laravel::auth::{Authenticatable, RememberToken};
use laravel::hash::PasswordHash;
use laravel::model::{Faker, IntoCreate, create, factory, model};
use laravel::str::{self, Uuid};
use laravel::time::Timestamp;

#[model]
#[derive(Authenticatable)]
pub struct User {
    pub id: u64,
    pub name: String,
    pub email: String,
    pub email_verified_at: Option<Timestamp>,
    #[serde(skip)]
    pub password: PasswordHash,
    #[serde(skip)]
    pub remember_token: Option<RememberToken>,
    /// Groups the user's Krusta conversations. Random (`str::uuid()`), so other users cannot
    /// guess it and claim it first.
    #[serde(skip)]
    pub krusta_resource: Uuid,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// Each user is a separate Krusta caller, with the caller id `user:<id>` (the owner of their
/// threads and runs, not their resource): they see only their own threads and runs.
impl krusta_laravel::KrustaUser for User {
    const KIND: &'static str = "user";
}

#[factory(User)]
pub struct UserFactory;

impl UserFactory {
    fn definition(fake: &mut Faker) -> impl IntoCreate<User> {
        create!(User {
            name: fake.name(),
            email: fake.unique().email(),
            email_verified_at: laravel::now(),
            password: "password",
            krusta_resource: str::uuid(),
        })
    }

    pub fn unverified(self) -> Self {
        self.state(|user, _| user.email_verified_at(None::<Timestamp>))
    }
}
