use bevy::app::App;

use crate::{BileDataPlugin, DataType, simple::storage::BileAddSimpleStorage};

struct IntToIntDataType;

impl DataType for IntToIntDataType {
	type Params = u32;
	type Data = u32;
	type Diff = i32;
}

#[test]
fn nothing() {
	let mut app = App::new();
	app.add_plugins(BileDataPlugin);
	app.add_simple_storage::<IntToIntDataType>();
	for _ in 0..4 { app.update(); }
}
