import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/pages/home/widgets/alert_banner.dart';
import 'package:app/app/presentation/pages/home/widgets/herd_panel.dart';
import 'package:app/app/presentation/pages/home/widgets/map_layer.dart';
import 'package:app/app/presentation/pages/home/widgets/top_bar.dart';
import 'package:app/app/presentation/shared/herd/app_drawer.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Map screen: the whole herd on a full-screen map, glass top bar with the
/// menu (☰), alert banner and a compact herd panel at the bottom.
class HomePage extends StatelessWidget {
  const HomePage({super.key});

  @override
  Widget build(BuildContext context) {
    return BlocListener<HomeController, HomeState>(
      listenWhen: (a, b) => a.noticeId != b.noticeId && b.notice != null,
      listener: (context, s) => ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(s.notice!))),
      child: Scaffold(
        drawer: const AppDrawer(current: Routes.home),
        body: LayoutBuilder(
          builder: (context, box) => Stack(
            children: [
              Positioned.fill(child: MapLayer(bottomPadding: box.maxHeight * 0.2)),
              const _TopScrim(),
              const SafeArea(
                child: Padding(
                  padding: EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.sm, BoviSpace.lg, 0),
                  child: Column(children: [TopBar(), SizedBox(height: BoviSpace.md), AlertBanner()]),
                ),
              ),
              const Positioned(
                left: BoviSpace.lg,
                right: BoviSpace.lg,
                bottom: BoviSpace.lg,
                child: SafeArea(top: false, child: HerdPanel()),
              ),
            ],
          ),
        ),
      ),
    );
  }
}

/// Top gradient so the status bar stays readable over the map.
class _TopScrim extends StatelessWidget {
  const _TopScrim();

  @override
  Widget build(BuildContext context) => IgnorePointer(
        child: Container(
          height: 150,
          decoration: BoxDecoration(
            gradient: LinearGradient(
              begin: Alignment.topCenter,
              end: Alignment.bottomCenter,
              colors: [BoviColors.background.withValues(alpha: 0.85), BoviColors.background.withValues(alpha: 0)],
            ),
          ),
        ),
      );
}
