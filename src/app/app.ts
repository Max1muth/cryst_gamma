import { Component, ElementRef, ViewChild, AfterViewInit, OnDestroy, NgZone, ChangeDetectorRef, ChangeDetectionStrategy } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { CommonModule } from '@angular/common';
import * as THREE from 'three';
import { OrbitControls } from 'three/addons/controls/OrbitControls.js';

interface VectorInfo {
  polar: number;
  azimuth: number;
  label: string;
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [FormsModule, CommonModule],
  templateUrl: './app.html',
  styleUrl: './app.css',
  changeDetection: ChangeDetectionStrategy.OnPush 
})
export class AppComponent implements AfterViewInit, OnDestroy {
  @ViewChild('rendererContainer') rendererContainer!: ElementRef;

  public isPlaneMode = false;
  private projectionPlane!: THREE.Mesh;
  private gridHelper!: THREE.GridHelper;

  public toggleMode() {
  this.isPlaneMode = !this.isPlaneMode;
  
  if (this.mainGroup) {
    // Скрываем или показываем сферу и её внутренности
    this.mainGroup.children.forEach(child => {
      if (!(child === this.customGroup)) {
        child.visible = !this.isPlaneMode;
      }
    });
  }

  // Управляем видимостью плоскости и сетки
  if (this.projectionPlane) this.projectionPlane.visible = this.isPlaneMode;
  if (this.gridHelper) this.gridHelper.visible = this.isPlaneMode;

  this.customGroup.children.forEach(child => {
    if (child.userData['isPerpendicular']) {
      child.visible = this.isPlaneMode;
    }
  });

  this.cdr.detectChanges();
  }

  public rotation: { [key: string]: number } = { A: 0, B: 0, C: 0 };
  public newDir = { x: '', y: '', z: '' };
  public lastCalculated: VectorInfo | null = null;

  private scene!: THREE.Scene;
  private camera!: THREE.PerspectiveCamera;
  private renderer!: THREE.WebGLRenderer;
  private controls!: OrbitControls;
  private frameId: number | null = null;
  private mainGroup!: THREE.Group;
  private customGroup!: THREE.Group;

  private raycaster = new THREE.Raycaster();
  private mouse = new THREE.Vector2();

  constructor(private ngZone: NgZone, private cdr: ChangeDetectorRef) {}

  // Стрелочная функция гарантирует, что 'this' всегда указывает на AppComponent
  private onMouseMove = (event: MouseEvent) => {
    if (!this.renderer) return;

    const rect = this.renderer.domElement.getBoundingClientRect();
    this.mouse.x = ((event.clientX - rect.left) / rect.width) * 2 - 1;
    this.mouse.y = -((event.clientY - rect.top) / rect.height) * 2 + 1;

    this.raycaster.setFromCamera(this.mouse, this.camera);
    
    // Ищем пересечения только в группе с нашими векторами (customGroup)
    const intersects = this.raycaster.intersectObjects(this.customGroup.children, true);

    if (intersects.length > 0) {
      // Ищем объект (Mesh), у которого есть данные в userData
      const hit = intersects.find(i => i.object instanceof THREE.Mesh && i.object.userData['info']);
      if (hit) {
        const info = hit.object.userData['info'];
        this.lastCalculated = info;
        
        // Визуальный отклик: увеличиваем точку
        this.customGroup.children.forEach(obj => {
          if (obj instanceof THREE.Mesh) obj.scale.set(1, 1, 1);
        });
        hit.object.scale.set(1.6, 1.6, 1.6);
        
        this.cdr.detectChanges();
      }
    }
  };

public addCustomDirection() {
    const x = parseFloat(this.newDir.x || '0');
    const y = parseFloat(this.newDir.y || '0');
    const z = parseFloat(this.newDir.z || '0');

    if (x === 0 && y === 0 && z === 0) return;

    const vec = new THREE.Vector3(x, y, z);
    const r = vec.length();
    const norm = vec.clone().normalize();
    
    const polar = Math.acos(y / r) * (180 / Math.PI);
    const azimuth = Math.atan2(z, x) * (180 / Math.PI);

    const info: VectorInfo = { polar, azimuth, label: `[${z} ${x} ${y}]` };
    this.lastCalculated = info;

    const color = 0x00ffcc;
    const sphereRadius = 4.98;
    const lineLength = 5.5; 
    const pointPos = norm.clone().multiplyScalar(sphereRadius);

    // 1. Основной луч
    const line = new THREE.Line(
      new THREE.BufferGeometry().setFromPoints([
        new THREE.Vector3(0,0,0), 
        norm.clone().multiplyScalar(lineLength)
      ]),
      new THREE.LineBasicMaterial({ color: 0xffff00, transparent: true, opacity: 0.7 })
    );
    
    // 2. Точка на сфере
    const dot = new THREE.Mesh(
      new THREE.SphereGeometry(0.05, 16, 16),
      new THREE.MeshBasicMaterial({ color: color, depthTest: false })
    );
    dot.position.copy(pointPos);
    dot.userData['info'] = info;
    dot.renderOrder = 999;

    // 3. Подпись
    const canvas = this.createCanvasLabel(`${z}|${x}|${y}`, 34, color, true);
    const sprite = new THREE.Sprite(new THREE.SpriteMaterial({ 
      map: new THREE.CanvasTexture(canvas),
      depthTest: false 
    }));
    sprite.position.copy(norm.clone().multiplyScalar(sphereRadius + 0.3));
    sprite.scale.set(0.8, 0.4, 1);
    sprite.renderOrder = 1000;

    // 4. ПЕРПЕНДИКУЛЯР
    const projectionGeom = new THREE.BufferGeometry().setFromPoints([
      pointPos,
      new THREE.Vector3(pointPos.x, 0, pointPos.z)
    ]);

    // Используем LineBasicMaterial, так как Dash часто капризничает
    const projectionLine = new THREE.Line(
      projectionGeom,
      new THREE.LineBasicMaterial({ 
        color: 0xffffff, 
        transparent: true, 
        opacity: 0.5,
        depthTest: false // Чтобы линия была видна скво_зь сферу/плоскость
      })
    );
    
    // Маленькая вспомогательная точка на самой плоскости
    const projectionDot = new THREE.Mesh(
      new THREE.SphereGeometry(0.03, 8, 8),
      new THREE.MeshBasicMaterial({ color: 0xffffff, transparent: true, opacity: 0.8, depthTest: false })
    );
    projectionDot.position.set(pointPos.x, 0, pointPos.z);

    // Присваиваем один флаг обоим объектам проекции
    projectionLine.visible = this.isPlaneMode;
    projectionDot.visible = this.isPlaneMode;
    projectionLine.userData['isPerpendicular'] = true;
    projectionDot.userData['isPerpendicular'] = true;

    this.customGroup.add(line, dot, sprite, projectionLine, projectionDot);
    this.newDir = { x: '', y: '', z: '' };
    this.cdr.detectChanges();
  }

  public resetRotation() {
    this.rotation = { A: 0, B: 0, C: 0 };
    if (this.mainGroup) this.mainGroup.rotation.set(0, 0, 0);
    this.controls.reset();
    this.lastCalculated = null;
    this.cdr.detectChanges();
  }

  public undoLastDirection() {
    if (this.customGroup.children.length >= 3) {
      for (let i = 0; i < 3; i++) {
        const lastChild = this.customGroup.children[this.customGroup.children.length - 1];
        if (lastChild) {
          if ((lastChild as any).geometry) (lastChild as any).geometry.dispose();
          if ((lastChild as any).material) (lastChild as any).material.dispose();
          this.customGroup.remove(lastChild);
        }
      }
      this.lastCalculated = null;
      this.cdr.detectChanges();
    }
  }

  ngAfterViewInit() {
    this.ngZone.runOutsideAngular(() => {
      this.initThree();
      this.createSceneObjects();
      this.animate();
      window.addEventListener('resize', this.onWindowResize);
    });
  }

  private initThree() {
    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color(0x050505);
    const container = this.rendererContainer.nativeElement;
    
    this.camera = new THREE.PerspectiveCamera(75, container.clientWidth / container.clientHeight, 0.1, 1000);
    this.camera.position.set(6, 6, 10);

    this.renderer = new THREE.WebGLRenderer({ antialias: true, precision: "highp" });
    this.renderer.setPixelRatio(window.devicePixelRatio);
    this.renderer.setSize(container.clientWidth, container.clientHeight);
    this.renderer.outputColorSpace = THREE.SRGBColorSpace;
    
    container.appendChild(this.renderer.domElement);
    container.addEventListener('mousemove', this.onMouseMove);

    // Настройка Raycaster
    this.raycaster.params.Line.threshold = 0.1;

    this.scene.add(new THREE.AmbientLight(0xffffff, 0.6));
    const light = new THREE.DirectionalLight(0xffffff, 1.2);
    light.position.set(5, 10, 7);
    this.scene.add(light);

    this.controls = new OrbitControls(this.camera, this.renderer.domElement);
    this.controls.enableDamping = true;
  }

  private onWindowResize = () => {
    const container = this.rendererContainer.nativeElement;
    this.camera.aspect = container.clientWidth / container.clientHeight;
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(container.clientWidth, container.clientHeight);
  };

  private createSceneObjects() {
    this.mainGroup = new THREE.Group();
    this.mainGroup.rotation.order = 'ZYX'; 
    this.customGroup = new THREE.Group();
    this.mainGroup.add(this.customGroup);

    // Сфера-сетка (без диагоналей)
    const geometry = new THREE.SphereGeometry(4.98, 64, 64);
    const edges = new THREE.EdgesGeometry(geometry);
    const sphereLines = new THREE.LineSegments(
      edges, 
      new THREE.LineBasicMaterial({ color: 0x00ffcc, transparent: true, opacity: 0.15 })
    );
    this.mainGroup.add(sphereLines);

    // Внутренняя сфера для объема (чуть меньше основной)
    const sphereInner = new THREE.Mesh(
      new THREE.SphereGeometry(4.98, 32, 32),
      new THREE.MeshBasicMaterial({ color: 0x000000, transparent: true, opacity: 0.3, depthWrite: false })
    );
    this.mainGroup.add(sphereInner);

    const axes = new THREE.AxesHelper(6.75);
    this.scene.add(axes);
    this.addAxisLabel('B', new THREE.Vector3(7, 0, 0), 0xff4444); 
    this.addAxisLabel('C', new THREE.Vector3(0, 7, 0), 0x44ff44); 
    this.addAxisLabel('A', new THREE.Vector3(0, 0, 7), 0x4444ff); 

      // Режим плоскости (нормаль C / Y)
    const planeSize = 10;
    const planeGeom = new THREE.PlaneGeometry(planeSize, planeSize);

    // ЗАГРУЗКА ТЕКСТУРЫ
    const textureLoader = new THREE.TextureLoader();
    // Укажи правильный путь к твоему файлу в assets
    const texture = textureLoader.load('img/wulf.bmp');
    
    
    // Включаем генерацию мип-мапов (уровней детализации для удаления)
    texture.generateMipmaps = true;
    texture.minFilter = THREE.LinearMipmapLinearFilter; // Мягкое переключение между уровнями
    texture.magFilter = THREE.LinearFilter;

    // МАКСИМАЛЬНАЯ ЧЕТКОСТЬ под углом (анизотропия)
    const maxAnisotropy = this.renderer.capabilities.getMaxAnisotropy();
    texture.anisotropy = maxAnisotropy; 

    texture.colorSpace = THREE.SRGBColorSpace;
    
    // Настройка текстуры для лучшего отображения
    texture.anisotropy = this.renderer.capabilities.getMaxAnisotropy();
    texture.colorSpace = THREE.SRGBColorSpace; // Для правильных цветов

    const planeMat = new THREE.MeshBasicMaterial({ 
      map: texture, // Накладываем картинку вместо цвета
      side: THREE.DoubleSide, 
      transparent: true, // Включаем прозрачность (если она есть в PNG)
      opacity: 0.8, // Делаем саму плоскость чуть прозрачной, чтобы видеть оси сквозь неё
      depthWrite: false // Чтобы не было конфликтов с прозрачностью точек
    });

    this.projectionPlane = new THREE.Mesh(planeGeom, planeMat);
    
    // Поворачиваем плоскость горизонтально (нормаль вдоль Y/C)
    this.projectionPlane.rotation.x = -Math.PI / 2; 
    
    // Чуть-чуть опускаем плоскость (на 0.01), чтобы оси AxesHelper (которые на Y=0) 
    // рисовались ПОВЕРХ картинки, а не мерцали
    this.projectionPlane.position.y = -0.01;
    
    this.projectionPlane.visible = false; // По умолчанию скрыта
    this.scene.add(this.projectionPlane);

    // Сетку GridHelper в этом режиме можно отключить, 
    // так как у нас теперь есть картинка-сетка
    // this.gridHelper.visible = false; 

    this.scene.add(this.mainGroup);
  }

  private createCanvasLabel(text: string, fontSize: number, color: number, isMono: boolean = false) {
    const canvas = document.createElement('canvas');
    const ctx = canvas.getContext('2d')!;
    canvas.width = 512; canvas.height = 256;
    ctx.font = `${isMono ? '' : 'Bold'} ${fontSize * 2}px ${isMono ? 'monospace' : 'Inter, Arial'}`;
    ctx.fillStyle = `#${new THREE.Color(color).getHexString()}`;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.fillText(text.replace(/\|/g, ' '), 256, 128);
    return canvas;
  }

  private addAxisLabel(text: string, position: THREE.Vector3, color: number) {
    const canvas = this.createCanvasLabel(text, 40, color);
    const sprite = new THREE.Sprite(new THREE.SpriteMaterial({ map: new THREE.CanvasTexture(canvas) }));
    sprite.position.copy(position);
    sprite.scale.set(1.2, 0.6, 1);
    this.scene.add(sprite);
  }

  private animate() {
    this.frameId = requestAnimationFrame(() => this.animate());
    if (this.mainGroup) {
      this.mainGroup.rotation.z = this.rotation['A'];
      this.mainGroup.rotation.x = this.rotation['B'];
      this.mainGroup.rotation.y = this.rotation['C'];
    }
    this.controls.update();
    this.renderer.render(this.scene, this.camera);
  }

  ngOnDestroy() {
    if (this.frameId) cancelAnimationFrame(this.frameId);
    if (this.renderer) {
      this.renderer.dispose();
      this.renderer.forceContextLoss();
    }
    const container = this.rendererContainer?.nativeElement;
    if (container) container.removeEventListener('mousemove', this.onMouseMove);
    window.removeEventListener('resize', this.onWindowResize);
  }
}