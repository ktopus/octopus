AC_SUBST([BUNDLE])
AC_ARG_ENABLE([modules],
              [AS_HELP_STRING([--enable-modules[[="box memcached stranslate feeder"]]],
                              [select module to build, silver(box), feeder and stranslate by default])],
              [octopus_modules=$enableval],
              [octopus_modules=${bundled_modules:-box memcached stranslate feeder}])

AC_ARG_ENABLE([update],
              [AS_HELP_STRING([--enable-update[[=yes]]], [enable update from git])],
              [update=$enableval], [update="yes"])
AS_IF([test "x$update" == xyes],
      [AC_MSG_NOTICE([Update modules/($octopus_modules) clients/($octopus_clients)])
       cd "${srcdir}"
       scripts/fetch-modules.sh `for m in $octopus_modules; do echo mod/$m; done; for c in $octopus_clients; do echo client/$c; done`
      ],
      [AC_MSG_NOTICE([No update modules/($octopus_modules) clients/($octopus_clients)])])

