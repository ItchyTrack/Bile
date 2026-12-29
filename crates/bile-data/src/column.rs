/// Implemented by every `column!` and `resource_column!` queue to expose its element type.
pub trait BileColumn {
	type Args;
}

// Each queue has its own component identity, even when the element type is shared.
#[macro_export]
macro_rules! bile_column {
	($name:ident<$dt:ident>, $item:ty) => {
		#[derive(Component)]
		pub struct $name<$dt: crate::DataType> {
			items: Vec<$item>,
			marker: std::marker::PhantomData<fn() -> $dt>,
		}
		impl<$dt: crate::DataType> Default for $name<$dt> {
			fn default() -> Self { Self { items: Vec::new(), marker: default() } }
		}
		impl<$dt: crate::DataType> std::ops::Deref for $name<$dt> {
			type Target = Vec<$item>;
			fn deref(&self) -> &Self::Target { &self.items }
		}
		impl<$dt: crate::DataType> std::ops::DerefMut for $name<$dt> {
			fn deref_mut(&mut self) -> &mut Self::Target { &mut self.items }
		}
		impl<$dt: crate::DataType> crate::BileColumn for $name<$dt> {
			type Args = $item;
		}
	};
}

// Singleton broadcast queue shared across entities, even when the element type is shared.
#[macro_export]
macro_rules! bile_resource_column {
	($name:ident<$dt:ident>, $item:ty) => {
		#[derive(Resource)]
		pub struct $name<$dt: crate::DataType> {
			items: Vec<$item>,
			marker: std::marker::PhantomData<fn() -> $dt>,
		}
		impl<$dt: crate::DataType> Default for $name<$dt> {
			fn default() -> Self { Self { items: Vec::new(), marker: default() } }
		}
		impl<$dt: crate::DataType> std::ops::Deref for $name<$dt> {
			type Target = Vec<$item>;
			fn deref(&self) -> &Self::Target { &self.items }
		}
		impl<$dt: crate::DataType> std::ops::DerefMut for $name<$dt> {
			fn deref_mut(&mut self) -> &mut Self::Target { &mut self.items }
		}
		impl<$dt: crate::DataType> crate::BileColumn for $name<$dt> {
			type Args = $item;
		}
	};
}
