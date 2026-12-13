# PIB de México

Este proyecto analiza el Producto Interno Bruto (PIB) de México desde una perspectiva sectorial y territorial, utilizando información desagregada por industria y entidad federativa conforme al Sistema de Clasificación Industrial de América del Norte (SCIAN).

Las cifras se presentan tanto a **precios corrientes** como a **precios constantes de 2018**. Los precios corrientes reflejan el valor de la producción considerando los precios de cada periodo, mientras que los precios constantes permiten comparar la evolución real de la producción eliminando el efecto de las variaciones en precios.

El PIB es una medida de la actividad económica y no constituye por sí mismo un indicador de bienestar, distribución del ingreso o calidad de vida. Por ello, los resultados deben interpretarse como una medida de la producción económica del país y sus entidades federativas.

## Fuentes de datos

La información utilizada en este proyecto proviene de fuentes oficiales del Instituto Nacional de Estadística y Geografía (INEGI), garantizando la consistencia metodológica y la confiabilidad de los datos empleados en el análisis.

* Producto Interno Bruto por industria
  Contiene las series del Sistema de Cuentas Nacionales de México con información del PIB desagregada por actividad económica, utilizando el Sistema de Clasificación Industrial de América del Norte (SCIAN).
  [https://www.inegi.org.mx/temas/pib/#tabulados](https://www.inegi.org.mx/temas/pib/#tabulados)

* Producto Interno Bruto por entidad federativa
  Contiene información anual del PIB para las 32 entidades federativas, desagregada por actividad económica y publicada en formato de datos abiertos.
  [https://www.inegi.org.mx/programas/pibent/2018/#datos_abiertos](https://www.inegi.org.mx/programas/pibent/2018/#datos_abiertos)


## ETL

El script `etl.py` se encarga de procesar y transformar los datos obtenidos del INEGI, convirtiéndolos en series de tiempo que pueden ser utilizadas por las distintas funciones de análisis y visualización del proyecto.

El proyecto también incluye un archivo `requirements.txt` con las dependencias necesarias para ejecutar los scripts.

## PIB por industria

El script `industrias.py` se encarga del procesamiento y análisis del Producto Interno Bruto (PIB) por industria a nivel nacional. Los datos provienen del Sistema de Cuentas Nacionales de México y están desagregados por actividad económica conforme al SCIAN.

Esta fuente cuenta con un mayor nivel de detalle que la base de datos estatal, al incluir un mayor número de industrias, lo que permite realizar análisis sectoriales más específicos de la estructura productiva del país.

La información tiene una periodicidad trimestral y se actualiza conforme el INEGI publica nuevos datos.

### Evolución anual

Mediante un gráfico tipo lollipop se muestra la evolución anual del valor de una industria específica durante los últimos 20 años, expresada en pesos constantes de 2018. Esta visualización permite analizar la trayectoria de largo plazo de una actividad económica, eliminando el efecto de los cambios en precios.

![PIB](./imgs/evolucion_PIB.png)

La función es personalizable y permite seleccionar cualquier industria disponible en el conjunto de datos, así como indicadores agregados como el PIB, el Valor Agregado Bruto (VAB) o las actividades primarias, secundarias y terciarias.

![Evolución 211](./imgs/evolucion_211.png)

### Participación del PIB

Esta función visualiza la evolución de la participación de una industria específica como porcentaje del PIB nacional durante los últimos 20 años. El cálculo se realiza utilizando valores en pesos constantes de 2018, lo que permite analizar los cambios en la estructura productiva sin el efecto de las variaciones en precios.

![Participación PIB](./imgs/participacion_211.png)

### Comparación industrias

Esta función genera un gráfico de múltiples líneas que permite comparar la evolución del valor económico de distintas industrias desde 1993, año en que inicia el registro disponible en la base de datos.

Los valores se expresan en pesos constantes de 2018, permitiendo analizar el crecimiento y comportamiento relativo de cada industria a lo largo del tiempo sin el efecto de las variaciones en precios.

![Comparación](./imgs/comparacion_211_3241_3251.png)

## PIB estatal

El análisis del PIB por entidad federativa se realiza mediante el script `estatal.py`, utilizando información anual publicada por el INEGI, con datos desagregados por estado y actividad económica conforme al SCIAN.

A diferencia del PIB por industria a nivel nacional, esta base de datos cuenta con un menor nivel de desagregación y un número más limitado de industrias disponibles. Sin embargo, la información es suficiente para realizar comparaciones entre entidades federativas y analizar la estructura productiva regional del país.

### PIB per cápita

Esta función genera un mapa de México que permite comparar el PIB per cápita entre las distintas entidades federativas. Puede utilizarse tanto para el PIB total como para una industria específica, permitiendo analizar las diferencias en la producción económica por habitante entre los estados. Para el cálculo se utilizan las estimaciones de población a mitad de año publicadas por el Consejo Nacional de Población (CONAPO).

![MAPA PIB](./imgs/mapa_PIB_2025.png)

Es importante señalar que un PIB per cápita más alto no significa necesariamente que los habitantes de una entidad sean más ricos o tengan un mayor nivel de bienestar. El indicador refleja el valor de los bienes y servicios producidos por habitante, por lo que una entidad puede presentar un PIB per cápita elevado debido a que las actividades económicas que concentra generan un mayor valor económico.

![Mapa Primarias](./imgs/mapa_1_2025.png)

### Composición VAB

Esta función genera una gráfica de barras normalizada que muestra la composición del Valor Agregado Bruto (VAB) de cada entidad federativa. La información se agrupa en tres grandes categorías: actividades primarias, secundarias y terciarias.

La visualización permite comparar la estructura productiva de los estados independientemente del tamaño de su economía.

![Composición VAB](./imgs/vab_estatal_2025.png)

### Evolución de la composición del VAB

Esta función genera una gráfica de barras apiladas que muestra la evolución de la composición del Valor Agregado Bruto (VAB) de una entidad federativa a lo largo del tiempo. La información se agrupa en tres grandes categorías: actividades primarias, secundarias y terciarias.

La visualización permite analizar cómo ha cambiado la estructura productiva de un estado a lo largo de los años, identificando la evolución de la participación de cada sector económico.

![Evolución VAB](./imgs/vab_Michoacán.png)

### Comparación interanual

Esta función genera una gráfica de barras que permite comparar el valor del PIB entre las distintas entidades federativas para dos años seleccionados. También puede utilizarse para comparar una industria específica. La visualización muestra tanto los valores absolutos como el cambio porcentual entre ambos años, facilitando el análisis de la evolución de cada entidad.

![Comparación internual](./imgs/interanual_PIB_2024_2025.png)

### Evolución anual por estado

Esta función es equivalente a la visualización de evolución anual del PIB por industria, pero permite seleccionar una entidad federativa específica. De esta forma, se puede analizar la evolución del PIB o de una industria determinada dentro de un estado a lo largo del tiempo.

![Evolución estatal](./imgs/evolucion_PIB_Campeche.png)

### Participación del PIB por estado

Esta función sigue la misma lógica que la visualización de participación del PIB por industria, pero permite seleccionar una entidad federativa específica. De esta forma, se puede analizar cómo ha evolucionado la participación de una industria dentro del PIB de un estado a lo largo del tiempo.

![Participación estatal](./imgs/participacion_21-1_Campeche.png)

## Conclusión

Los datos disponibles permiten obtener una gran cantidad de información sobre la estructura, evolución y distribución territorial de la actividad económica en México. Las distintas visualizaciones desarrolladas facilitan el análisis desde diferentes perspectivas, tanto a nivel nacional como estatal.

El proyecto continuará ampliándose con nuevas visualizaciones y análisis a medida que se incorporen nuevas ideas y se explore la información disponible.