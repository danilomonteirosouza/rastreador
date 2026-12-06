import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

/// Contract every screen implements.
///
/// A screen is a self-contained module: it registers its own dependencies
/// (controller, page-level widgets) and declares its own routes. The global
/// injection only iterates the module list, so deleting a screen folder and
/// its entry in that list removes the feature without breaking the others.
abstract class PageModule {
  const PageModule();

  /// Unique name (also used as the route name).
  String get name;

  /// Registers this screen's dependencies.
  void register(GetIt di);

  /// Routes exposed by this screen.
  List<RouteBase> get routes;
}
