import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/pages/home/widgets/alert_banner.dart';
import 'package:app/app/presentation/pages/home/widgets/data_sheet.dart';
import 'package:app/app/presentation/pages/home/widgets/map_actions.dart';
import 'package:app/app/presentation/pages/home/widgets/map_layer.dart';
import 'package:app/app/presentation/pages/home/widgets/top_bar.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Home: full-screen map, glass top bar, floating actions and a draggable data sheet.
class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> {
  static const double _sheetMin = 0.24;
  static const double _sheetInitial = 0.36;
  final ValueNotifier<double> _sheetExtent = ValueNotifier(_sheetInitial);

  @override
  void dispose() {
    _sheetExtent.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return BlocListener<HomeController, HomeState>(
      listenWhen: (a, b) => a.noticeId != b.noticeId && b.notice != null,
      listener: (context, s) => ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(s.notice!))),
      child: Scaffold(
        body: LayoutBuilder(
          builder: (context, box) => Stack(
            children: [
              Positioned.fill(child: MapLayer(height: box.maxHeight, sheetMin: _sheetMin)),
              const _TopScrim(),
              const SafeArea(
                child: Padding(
                  padding: EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.sm, BoviSpace.lg, 0),
                  child: Column(children: [TopBar(), SizedBox(height: BoviSpace.md), AlertBanner()]),
                ),
              ),
              ValueListenableBuilder<double>(
                valueListenable: _sheetExtent,
                builder: (context, extent, child) =>
                    Positioned(right: BoviSpace.lg, bottom: box.maxHeight * extent + BoviSpace.lg, child: child!),
                child: const MapActions(),
              ),
              NotificationListener<DraggableScrollableNotification>(
                onNotification: (n) {
                  _sheetExtent.value = n.extent;
                  return false;
                },
                child: DraggableScrollableSheet(
                  initialChildSize: _sheetInitial,
                  minChildSize: _sheetMin,
                  maxChildSize: 0.75,
                  snap: true,
                  snapSizes: const [_sheetInitial],
                  builder: (context, scroll) => DataSheet(scroll: scroll),
                ),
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
