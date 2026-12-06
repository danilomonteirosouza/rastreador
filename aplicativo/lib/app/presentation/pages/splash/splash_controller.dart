import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Restores the remembered session while the splash plays, then emits the
/// next route name (`null` while still loading).
class SplashController extends Cubit<String?> {
  SplashController({required AuthSession authSession, this.minimumDuration = AppConstants.splashMinimum})
      : _auth = authSession,
        super(null);

  final AuthSession _auth;
  final Duration minimumDuration;

  Future<void> start() async {
    await Future.wait([_auth.restore(), Future<void>.delayed(minimumDuration)]);
    if (!isClosed) emit(_auth.state.isAuthenticated ? Routes.home : Routes.login);
  }
}
