use serde::Deserialize;
#[derive(Deserialize, Debug)]
pub struct Settings {
    pub x: f64,
    pub y: i32,
    pub z: f64,
}
